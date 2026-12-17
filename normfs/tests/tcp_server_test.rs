mod common;

use bytes::Bytes;
use common::{entries, memory_fs};
use normfs::proto::{read_response, Request, ServerResponse};
use normfs::server::Server;
use normfs::{NormFS, NormFsSettings, QueueSettings, ReadPosition, UintN};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

async fn connect(fs: Arc<NormFS>) -> TcpStream {
    let server = Server::new("127.0.0.1:0".parse().unwrap(), fs)
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(async move { server.run().await });
    TcpStream::connect(addr).await.unwrap()
}

fn message(request: &Request) -> Vec<u8> {
    let payload = request.encode().unwrap();
    let mut out = (payload.len() as u64).to_le_bytes().to_vec();
    out.extend_from_slice(&payload);
    out
}

async fn read_response<R: AsyncReadExt + Unpin>(stream: &mut R) -> ServerResponse {
    let size = stream.read_u64_le().await.unwrap();
    let mut payload = vec![0; size as usize];
    stream.read_exact(&mut payload).await.unwrap();
    ServerResponse::decode(payload.into()).unwrap()
}

#[tokio::test]
async fn setup_reports_both_identities_without_a_mesh_listener() {
    let dir = TempDir::new().unwrap();
    let fs = memory_fs(&dir, QueueSettings::default()).await;
    let mut stream = connect(fs.clone()).await;
    stream
        .write_all(&message(&Request::Setup {
            version: 1,
            mesh_share: Default::default(),
        }))
        .await
        .unwrap();
    let response = read_response(&mut stream).await;
    let setup = response.setup().unwrap();
    assert_eq!(setup.version(), 1);
    assert_eq!(setup.instance_id(), fs.get_instance_id());
    assert_eq!(setup.instance_id_bytes(), fs.get_instance_id_bytes());
    assert_eq!(
        setup.mesh_peer_id().as_ref(),
        fs.get_mesh_peer_id().as_bytes()
    );
    assert_eq!(setup.mesh_status(), normfs::proto::MeshStatus::Disabled);
    assert!(!dir.path().join(".mesh").exists());
}

#[tokio::test]
async fn tcp_setup_tracks_a_mesh_listener_without_changing_the_server_id() {
    use normfs::proto::MeshStatus;
    use normfs::server::mesh::MeshConfig;

    let dir = TempDir::new().unwrap();
    let fs = memory_fs(&dir, QueueSettings::default()).await;
    let mut stream = connect(fs.clone()).await;
    let peer = fs.get_mesh_peer_id();
    let cfg = MeshConfig::new("127.0.0.1:0".parse().unwrap());
    let endpoint = cfg.bind(fs.clone()).await.unwrap();
    let message = message(&Request::Setup {
        version: 1,
        mesh_share: Default::default(),
    });
    stream.write_all(&message).await.unwrap();
    let reply = read_response(&mut stream).await;
    let setup = reply.setup().unwrap();
    assert_eq!(setup.mesh_peer_id().as_ref(), peer.as_bytes());
    assert_eq!(setup.mesh_status(), MeshStatus::Enabled);

    endpoint.run_until(async { Ok(()) }).await.unwrap();
    stream.write_all(&message).await.unwrap();
    let reply = read_response(&mut stream).await;
    let setup = reply.setup().unwrap();
    assert_eq!(setup.mesh_peer_id().as_ref(), peer.as_bytes());
    assert_eq!(setup.mesh_status(), MeshStatus::Disabled);
}

fn write_message(write_id: u64, queue: &str, data: Vec<u8>) -> Vec<u8> {
    message(&Request::Write {
        write_id,
        queue_id: queue,
        packets: &[Bytes::from(data)],
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_from_one_connection_land_in_order() {
    let dir = TempDir::new().unwrap();
    let fs = memory_fs(&dir, QueueSettings::default()).await;
    let mut stream = connect(fs.clone()).await;

    const N: u64 = 2000;
    let mut burst = Vec::new();
    for i in 0..N {
        burst.extend(write_message(i, "order", i.to_le_bytes().to_vec()));
    }
    stream.write_all(&burst).await.unwrap();
    for _ in 0..N {
        let response = read_response(&mut stream).await;
        assert_eq!(response.write().unwrap().result_value(), 0);
    }

    let got = entries(&fs, "order", N as usize).await;
    assert_eq!(got.len(), N as usize);
    if let Some(i) = (0..N).position(|i| got[i as usize] != i) {
        panic!("entry {i} holds write {}", got[i]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_bigger_than_the_first_buffer_arrives_whole() {
    let dir = TempDir::new().unwrap();
    let fs = Arc::new(
        NormFS::new(dir.path().to_path_buf(), NormFsSettings::default())
            .await
            .unwrap(),
    );
    let mut stream = connect(fs.clone()).await;

    const N: u64 = 100;
    let packet = |i: u64| Bytes::from(i.to_le_bytes().repeat(256));
    let request = Request::Write {
        write_id: 1,
        queue_id: "big",
        packets: &(0..N).map(packet).collect::<Vec<_>>(),
    };
    let bytes = message(&request);
    assert!(bytes.len() > 3 * 65536);
    for chunk in bytes.chunks(7000) {
        stream.write_all(chunk).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        read_response(&mut stream)
            .await
            .write()
            .unwrap()
            .result_value(),
        0
    );

    let (tx, mut rx) = mpsc::channel(N as usize + 1);
    fs.read(
        &fs.resolve("big"),
        ReadPosition::Absolute(UintN::zero()),
        N,
        1,
        tx,
    )
    .await
    .unwrap();
    for i in 0..N {
        assert_eq!(rx.recv().await.unwrap().data, packet(i), "entry {i}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stuck_queue_holds_up_only_its_own_writes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    let mut settings = NormFsSettings::all_active();
    settings.max_memory_usage = 1024 * 1024;
    settings.wal_settings.flush_max_retries = u32::MAX;
    settings.wal_settings.flush_retry_delay = Duration::from_millis(20);
    let fs = Arc::new(NormFS::new(path.clone(), settings).await.unwrap());
    let stuck = fs.resolve("stuck");
    fs.ensure_queue_exists_for_write(&stuck).await.unwrap();
    let first_file =
        UintN::from(1u64).to_file_path(stuck.to_wal_dir(&path).to_str().unwrap(), "wal");
    normfs_wal::fail_flushes(&first_file, u32::MAX);
    let block = Bytes::from(vec![0u8; 200 * 1024]);
    while fs.try_enqueue(&stuck, block.clone()).is_ok() {}

    let mut stream = connect(fs).await;
    let mut burst = write_message(1, "stuck", vec![0; 200 * 1024]);
    burst.extend(message(&Request::Ping {
        sequence: 1,
        client_timestamp_ns: 0,
    }));
    burst.extend(write_message(2, "healthy", vec![1; 16]));
    stream.write_all(&burst).await.unwrap();

    let answered = tokio::time::timeout(Duration::from_secs(3), async {
        let (mut ponged, mut written) = (false, false);
        while !(ponged && written) {
            let response = read_response(&mut stream).await;
            ponged |= response.ping().is_some();
            written |= response.write().is_some_and(|w| w.write_id() == 2);
        }
    })
    .await;
    normfs_wal::heal(&first_file);
    answered.expect("a stuck queue held up a ping and a write to another queue");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follow_past_the_limit_is_refused() {
    const FOLLOWS: u64 = 256;
    let dir = TempDir::new().unwrap();
    let fs = memory_fs(&dir, QueueSettings::default()).await;
    let mut stream = connect(fs).await;
    stream
        .write_all(&write_message(0, "follow", vec![1]))
        .await
        .unwrap();
    assert_eq!(
        read_response(&mut stream)
            .await
            .write()
            .unwrap()
            .result_value(),
        0
    );

    let mut burst = Vec::new();
    for read_id in 0..=FOLLOWS {
        burst.extend(message(&Request::Read {
            read_id,
            queue_id: "follow",
            step: 1,
            offset: None,
            limit: 0,
            accept_encodings: &[],
        }));
    }
    burst.extend(message(&Request::Ping {
        sequence: 1,
        client_timestamp_ns: 0,
    }));
    stream.write_all(&burst).await.unwrap();

    let (mut refused, mut ponged) = (false, false);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(refused && ponged) {
            let response = read_response(&mut stream).await;
            if let Some(read) = response.read() {
                if read.result() == read_response::Result::RrServerError {
                    assert_eq!(read.read_id(), FOLLOWS);
                    refused = true;
                }
            }
            ponged |= response.ping().is_some();
        }
    })
    .await
    .expect("the extra follow was not refused or the ping went unanswered");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_request_closes_the_connection_a_follow_holds() {
    let dir = TempDir::new().unwrap();
    let fs = memory_fs(&dir, QueueSettings::default()).await;
    let mut stream = connect(fs).await;
    stream
        .write_all(&write_message(0, "follow", vec![1]))
        .await
        .unwrap();
    assert_eq!(
        read_response(&mut stream)
            .await
            .write()
            .unwrap()
            .result_value(),
        0
    );
    let follow = Request::Read {
        read_id: 1,
        queue_id: "follow",
        step: 1,
        offset: None,
        limit: 0,
        accept_encodings: &[],
    };
    stream.write_all(&message(&follow)).await.unwrap();
    // field number 0, which no decoder accepts
    stream
        .write_all(&[2, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        let mut sink = Vec::new();
        stream.read_to_end(&mut sink).await
    })
    .await
    .expect("the connection stayed open")
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_request_drops_replies_a_stalled_client_never_read() {
    const RECORD: usize = 1024 * 1024;
    const RECORDS: u64 = 32;
    let dir = TempDir::new().unwrap();
    let settings = NormFsSettings {
        mem_page_size: 4 * 1024 * 1024,
        max_memory_usage: 256 * 1024 * 1024,
        queue_settings: QueueSettings::all_active().with_default_persist(normfs::Persist::MEMORY),
        ..NormFsSettings::default()
    };
    let fs = Arc::new(
        NormFS::new(dir.path().to_path_buf(), settings)
            .await
            .unwrap(),
    );
    let server = Server::new("127.0.0.1:0".parse().unwrap(), fs)
        .await
        .unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(async move { server.run().await });
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(32 * 1024).unwrap();
    let mut stream = socket.connect(addr).await.unwrap();
    for i in 0..RECORDS {
        stream
            .write_all(&write_message(i, "big", vec![7; RECORD]))
            .await
            .unwrap();
        assert_eq!(
            read_response(&mut stream)
                .await
                .write()
                .unwrap()
                .result_value(),
            0
        );
    }
    let read = Request::Read {
        read_id: 1,
        queue_id: "big",
        step: 1,
        offset: None,
        limit: RECORDS,
        accept_encodings: &[],
    };
    stream.write_all(&message(&read)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    stream
        .write_all(&[2, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    // A drain would deliver all 32 replies; an abort leaves only what the
    // kernels already held, which on Windows can be a whole reply.
    let mut got = 0;
    let mut buf = vec![0; 64 * 1024];
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Ok(n @ 1..) = stream.read(&mut buf).await {
            got += n;
        }
    })
    .await
    .expect("the connection stayed open");
    assert!(
        got < 4 * RECORD,
        "{got} bytes reached a client that stopped reading"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_go_out_while_the_client_keeps_sending() {
    let dir = TempDir::new().unwrap();
    let fs = Arc::new(
        NormFS::new(dir.path().to_path_buf(), NormFsSettings::default())
            .await
            .unwrap(),
    );
    let (mut rd, mut wr) = connect(fs).await.into_split();

    const ENTRIES: u64 = 1000;
    let request = Request::Write {
        write_id: 1,
        queue_id: "big",
        packets: &(0..ENTRIES)
            .map(|_| Bytes::from(vec![7u8; 4000]))
            .collect::<Vec<_>>(),
    };
    wr.write_all(&message(&request)).await.unwrap();
    assert_eq!(
        read_response(&mut rd).await.write().unwrap().result_value(),
        0
    );
    let read = Request::Read {
        read_id: 1,
        queue_id: "big",
        step: 1,
        offset: None,
        limit: ENTRIES,
        accept_encodings: &[],
    };
    wr.write_all(&message(&read)).await.unwrap();

    // Empty frames, the keepalives, for as long as the socket takes them.
    let keepalives = tokio::spawn(async move {
        let zeros = vec![0u8; 1 << 20];
        for _ in 0..200 {
            wr.write_all(&zeros).await.unwrap();
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let replies = async {
        let mut entries = 0;
        while entries < ENTRIES {
            if read_response(&mut rd).await.read().unwrap().result()
                == read_response::Result::RrEntry
            {
                entries += 1;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), replies)
        .await
        .expect("the replies never came");
    if keepalives.is_finished() {
        keepalives.await.expect("the keepalives failed");
        panic!("the read waited for the keepalives to end");
    }
    keepalives.abort();
}
