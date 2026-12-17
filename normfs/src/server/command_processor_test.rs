use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use normfs_types::events::{self, SystemEvent, SystemEvents};
use normfs_types::{DataSource, QueueIdResolver, ReadEntry};
use tokio::sync::{mpsc, Mutex as AsyncMutex, Semaphore};
use uintn::UintN;

use super::command_processor::{encoded_with, RawReport, PEAK};
use crate::proto::Encoding;
use crate::read_wait::ReadWait;

// Other blocking compressions would corrupt the process-wide peak counter's cap check.
static BLOCKING_TEST: AsyncMutex<()> = AsyncMutex::const_new(());

/// Events, entries and bytes reported as sent raw.
#[derive(Default)]
struct RawCount(Mutex<(u64, u64, u64)>);

impl SystemEvents for RawCount {
    fn emit(&self, event: SystemEvent) {
        if let SystemEvent::SentUncompressed { entries, bytes, .. } = event {
            let mut count = self.0.lock().unwrap();
            *count = (count.0 + 1, count.1 + entries, count.2 + bytes);
        }
    }
}

fn quiet() -> RawReport {
    (
        events::discard(),
        QueueIdResolver::new("test").resolve("read"),
    )
}

fn record(i: u64) -> Bytes {
    let mut out = Vec::new();
    for pid in 0..2000 {
        out.extend(format!("{i} pid={pid} user=root status=sleeping\n").bytes());
    }
    Bytes::from(out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_compressed_reads_share_one_cap_and_keep_order() {
    let _exclusive = BLOCKING_TEST.lock().await;
    const READS: u64 = 30;
    const ENTRIES: u64 = 20;
    const SLOTS: usize = 3;
    let slots = Arc::new(Semaphore::new(SLOTS));
    PEAK.store(0, SeqCst);

    let mut reads = Vec::new();
    for _ in 0..READS {
        let (tx, rx) = mpsc::channel(2048);
        for i in 0..ENTRIES {
            let entry = ReadEntry::new(UintN::from(i), record(i), DataSource::Memory);
            tx.send(entry).await.unwrap();
        }
        drop(tx);
        reads.push(encoded_with(rx, true, slots.clone(), quiet(), None));
    }
    for mut out in reads {
        for i in 0..ENTRIES {
            let (entry, (data, encoding)) = out.recv().await.unwrap();
            assert_eq!(entry.id, UintN::from(i));
            let data = match encoding {
                Encoding::EncZstd => Bytes::from(normfs_store::zstd_decompress(&data).unwrap()),
                Encoding::EncNone => data,
            };
            assert_eq!(data, record(i));
        }
    }
    let peak = PEAK.load(SeqCst);
    assert!(
        peak <= SLOTS,
        "{peak} compressions ran at once, the cap is {SLOTS}"
    );
}

#[tokio::test]
async fn a_follow_keeps_draining_while_every_slot_is_taken() {
    const ENTRIES: u64 = 2100;
    let slots = Arc::new(Semaphore::new(0));
    let (tx, rx) = mpsc::channel(2048);
    let raw = Arc::new(RawCount::default());
    let queue = QueueIdResolver::new("test").resolve("follow");
    let mut out = encoded_with(rx, true, slots, (raw.clone(), queue), None);
    let reader = tokio::spawn(async move {
        let mut raw = 0;
        while let Some((_, (_, encoding))) = out.recv().await {
            assert_eq!(encoding, Encoding::EncNone);
            raw += 1;
        }
        raw
    });
    // Large enough to need a slot; smaller ones compress on the sending task.
    let data = Bytes::from(vec![7u8; 64 * 1024]);
    for i in 0..ENTRIES {
        let entry = ReadEntry::new(UintN::from(i), data.clone(), DataSource::Memory);
        tx.try_send(entry)
            .unwrap_or_else(|_| panic!("the follow's channel filled at entry {i}"));
        tokio::task::yield_now().await;
    }
    drop(tx);
    assert_eq!(reader.await.unwrap(), ENTRIES);
    let (events, entries, bytes) = *raw.0.lock().unwrap();
    assert_eq!((entries, bytes), (ENTRIES, ENTRIES * 64 * 1024));
    assert!(events <= 2, "{events} events for one read under 30 seconds");
}

#[test]
fn a_follow_keeps_draining_past_a_stuck_compression() {
    let _exclusive = BLOCKING_TEST.blocking_lock();
    const ENTRIES: u64 = 2100;
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (release, gate) = std::sync::mpsc::channel::<()>();
    rt.spawn_blocking(move || gate.recv());
    rt.block_on(async {
        let raw = Arc::new(RawCount::default());
        let queue = QueueIdResolver::new("test").resolve("follow");
        let (tx, rx) = mpsc::channel(2048);
        let mut out = encoded_with(
            rx,
            true,
            Arc::new(Semaphore::new(1)),
            (raw.clone(), queue),
            Some(ReadWait::start("abandoned-compression".into())),
        );
        let reader = tokio::spawn(async move {
            let mut n = 0;
            while out.recv().await.is_some() {
                n += 1;
            }
            n
        });
        for i in 0..ENTRIES {
            let entry = ReadEntry::new(UintN::from(i), record(i), DataSource::Memory);
            tx.try_send(entry)
                .unwrap_or_else(|_| panic!("the follow's channel filled at entry {i}"));
            tokio::task::yield_now().await;
        }
        drop(tx);
        assert_eq!(reader.await.unwrap(), ENTRIES);
        assert_eq!(raw.0.lock().unwrap().1, ENTRIES);
        assert!(crate::read_wait::ended_read("abandoned-compression").is_none());
    });
    release.send(()).unwrap();
    let line = rt.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(line) = crate::read_wait::ended_read("abandoned-compression") {
                    break line;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap()
    });
    assert!(line.contains(" compress="), "{line}");
}

#[tokio::test]
async fn a_small_entry_compresses_without_a_slot() {
    let (tx, rx) = mpsc::channel(4);
    let mut out = encoded_with(rx, true, Arc::new(Semaphore::new(0)), quiet(), None);
    let data = Bytes::from(vec![7u8; 2048]);
    tx.send(ReadEntry::new(
        UintN::from(0u64),
        data.clone(),
        DataSource::Memory,
    ))
    .await
    .unwrap();
    drop(tx);
    let (_, (packed, encoding)) = out.recv().await.unwrap();
    assert_eq!(encoding, Encoding::EncZstd);
    assert_eq!(normfs_store::zstd_decompress(&packed).unwrap(), data);
}

async fn raw_entries(source: DataSource) -> usize {
    const ENTRIES: u64 = 64;
    let (tx, rx) = mpsc::channel(ENTRIES as usize);
    let mut out = encoded_with(rx, true, Arc::new(Semaphore::new(0)), quiet(), None);
    let data = Bytes::from(vec![7u8; 2048]);
    for i in 0..ENTRIES {
        tx.send(ReadEntry::new(UintN::from(i), data.clone(), source))
            .await
            .unwrap();
    }
    drop(tx);
    let mut raw = 0;
    while let Some((_, (_, encoding))) = out.recv().await {
        raw += usize::from(encoding == Encoding::EncNone);
    }
    raw
}

#[tokio::test]
async fn a_follow_falling_behind_sends_small_entries_raw() {
    assert!(raw_entries(DataSource::Memory).await > 0);
}

#[tokio::test]
async fn a_read_from_disk_compresses_every_small_entry() {
    assert_eq!(raw_entries(DataSource::DiskStore).await, 0);
}

#[tokio::test]
async fn a_starved_read_logs_its_wait() {
    for compress in [false, true] {
        let wait = ReadWait::start("read_id: 1".into());
        let probe = wait.following();
        let (tx, rx) = mpsc::channel(4);
        let mut out = encoded_with(
            rx,
            compress,
            Arc::new(Semaphore::new(1)),
            quiet(),
            Some(wait),
        );
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            let entry = ReadEntry::new(
                UintN::from(0u64),
                Bytes::from(vec![7u8; 2048]),
                DataSource::DiskStore,
            );
            tx.send(entry).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        });
        assert!(out.recv().await.is_some());
        assert!(out.recv().await.is_none());
        let (n, total) = probe.waits();
        assert_eq!(n, 2, "compress={compress}");
        assert_eq!(
            probe.line().contains(" compress="),
            compress,
            "{}",
            probe.line()
        );
        assert!(total >= std::time::Duration::from_millis(50), "{total:?}");
    }
}

#[tokio::test]
async fn an_ended_read_reports_its_last_inline_compression() {
    let label = "last-inline-compression";
    let (tx, rx) = mpsc::channel(4);
    let data = Bytes::from(vec![7u8; 8192]);
    let mut out = encoded_with(
        rx,
        true,
        Arc::new(Semaphore::new(0)),
        quiet(),
        Some(ReadWait::start(label.into())),
    );
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    tx.send(ReadEntry::new(
        UintN::from(0u64),
        data.clone(),
        DataSource::DiskStore,
    ))
    .await
    .unwrap();
    drop(tx);
    let (_, (packed, encoding)) = out.recv().await.unwrap();
    assert_eq!(encoding, Encoding::EncZstd);
    assert_eq!(normfs_store::zstd_decompress(&packed).unwrap(), data);
    assert!(out.recv().await.is_none());
    let line = crate::read_wait::ended_read(label).unwrap();
    assert!(line.contains(" compress="), "{line}");
}

#[test]
fn an_ended_read_reports_its_last_blocking_compression() {
    let _exclusive = BLOCKING_TEST.blocking_lock();
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (release, gate) = std::sync::mpsc::channel::<()>();
    rt.spawn_blocking(move || gate.recv());
    rt.block_on(async {
        let label = "last-blocking-compression";
        let (tx, rx) = mpsc::channel(4);
        let mut out = encoded_with(
            rx,
            true,
            Arc::new(Semaphore::new(1)),
            quiet(),
            Some(ReadWait::start(label.into())),
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let data = Bytes::from(vec![7u8; 64 * 1024]);
        tx.send(ReadEntry::new(
            UintN::from(0u64),
            data.clone(),
            DataSource::DiskStore,
        ))
        .await
        .unwrap();
        drop(tx);
        tokio::task::yield_now().await;
        let early = crate::read_wait::ended_read(label);
        release.send(()).unwrap();
        let (_, (packed, encoding)) = out.recv().await.unwrap();
        assert_eq!(encoding, Encoding::EncZstd);
        assert_eq!(normfs_store::zstd_decompress(&packed).unwrap(), data);
        assert!(out.recv().await.is_none());
        assert!(early.is_none(), "{early:?}");
        let line = crate::read_wait::ended_read(label).unwrap();
        assert!(line.contains(" compress="), "{line}");
    });
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn setup_only_shares_the_active_hosts_invite_on_explicit_viewer_request() {
    use crate::proto::{ClientRequest, MeshShare, Request, ServerResponse};
    use crate::server::{mesh::MeshConfig, websocket::WebSocketResponseSender, CommandProcessor};
    use crate::{NormFS, NormFsSettings};

    async fn setup(processor: &CommandProcessor, share: MeshShare) -> ServerResponse {
        let request = Request::Setup {
            version: 1,
            mesh_share: share,
        }
        .encode()
        .unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let sender = Arc::new(WebSocketResponseSender::new("viewer".into(), tx));
        processor
            .handle_request(ClientRequest::decode(request.into()).unwrap(), sender)
            .await;
        ServerResponse::decode(rx.recv().await.unwrap().unwrap().into()).unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let fs = Arc::new(
        NormFS::new(dir.path().to_owned(), NormFsSettings::default())
            .await
            .unwrap(),
    );
    let host = MeshConfig::new("127.0.0.1:0".parse().unwrap())
        .bind(fs.clone())
        .await
        .unwrap();
    let ordinary = CommandProcessor::new(fs.clone());
    let viewer = ordinary
        .clone()
        .with_mesh_invite(Some(host.invite().clone()));
    let mut other = host.invite().clone();
    other.node_id = ncmesh::NodeId([7; 48]);
    let mismatched = ordinary.clone().with_mesh_invite(Some(other));

    for p in [&ordinary, &mismatched] {
        assert!(setup(p, MeshShare::Invite)
            .await
            .setup()
            .unwrap()
            .mesh_invite()
            .is_empty());
    }
    for _ in 0..2 {
        assert!(setup(&viewer, MeshShare::None)
            .await
            .setup()
            .unwrap()
            .mesh_invite()
            .is_empty());
        let reply = setup(&viewer, MeshShare::Invite).await;
        let shared = reply.setup().unwrap();
        assert!(shared.mesh_invite() == host.invite().to_uri());
        assert!(!format!("{reply:?} {shared:?}").contains("ncmesh://"));
    }
    host.run_until(async { Ok(()) }).await.unwrap();
    assert!(setup(&viewer, MeshShare::Invite)
        .await
        .setup()
        .unwrap()
        .mesh_invite()
        .is_empty());
    fs.close().await.unwrap();
}
