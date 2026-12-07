use crate::DiskUsage;
use crate::backend::{Backend, BackendError, BackendFuture, Body, End, local_store};
use crate::header::{CompressionType, EncryptionType};
use crate::layer::Layer;
use crate::offloader::{QueueOffloader, UploadFilter, UploadTarget};
use crate::store_file;
use bytes::Bytes;
use normfs_crypto::CryptoContext;
use normfs_types::events::{self, SystemEvent, SystemEvents, UploadFailure};
use normfs_types::{DataSource, QueueId, QueueIdResolver};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use uintn::UintN;

/// A bucket in memory that turns the first `refuse` puts away, and answers
/// the next `lose` puts with an error after keeping the file.
#[derive(Default)]
pub(crate) struct Memory {
    pub(crate) files: Mutex<BTreeMap<(String, UintN), Bytes>>,
    refuse: Mutex<u32>,
    pub(crate) lose: Mutex<u32>,
    /// Puts and size lookups, in order.
    ops: Mutex<Vec<(UintN, &'static str)>>,
}

impl Backend for Memory {
    fn source(&self) -> DataSource {
        DataSource::Cloud
    }

    fn key(&self, queue: &QueueId, file_id: &UintN) -> String {
        format!("{queue}/{file_id}")
    }

    fn put<'a>(&'a self, q: &'a QueueId, id: &'a UintN, body: Body) -> BackendFuture<'a, ()> {
        self.ops.lock().unwrap().push((id.clone(), "put"));
        Box::pin(async move {
            {
                let mut refuse = self.refuse.lock().unwrap();
                if *refuse > 0 {
                    *refuse -= 1;
                    return Err(BackendError::Status(503));
                }
            }
            let data = match body {
                Body::Runs(runs) => runs.concat().into(),
                Body::Stream { mut file, .. } => {
                    let mut buf = Vec::new();
                    file.read_to_end(&mut buf).await?;
                    Bytes::from(buf)
                }
            };
            self.files
                .lock()
                .unwrap()
                .insert((q.to_string(), id.clone()), data);
            let mut lose = self.lose.lock().unwrap();
            if *lose > 0 {
                *lose -= 1;
                return Err(BackendError::Status(500));
            }
            Ok(())
        })
    }

    fn get<'a>(&'a self, q: &'a QueueId, id: &'a UintN) -> BackendFuture<'a, Option<Bytes>> {
        let found = self
            .files
            .lock()
            .unwrap()
            .get(&(q.to_string(), id.clone()))
            .cloned();
        Box::pin(async move { Ok(found) })
    }

    fn body<'a>(&'a self, q: &'a QueueId, id: &'a UintN) -> BackendFuture<'a, Option<Body>> {
        Box::pin(async move { Ok(self.get(q, id).await?.map(|b| Body::Runs(vec![b]))) })
    }

    fn get_range<'a>(
        &'a self,
        q: &'a QueueId,
        id: &'a UintN,
        offset: u64,
        len: u64,
    ) -> BackendFuture<'a, Option<Bytes>> {
        Box::pin(async move {
            Ok(self.get(q, id).await?.map(|b| {
                let start = (offset as usize).min(b.len());
                b.slice(start..(start + len as usize).min(b.len()))
            }))
        })
    }

    fn size<'a>(&'a self, q: &'a QueueId, id: &'a UintN) -> BackendFuture<'a, Option<u64>> {
        self.ops.lock().unwrap().push((id.clone(), "size"));
        Box::pin(async move { Ok(self.get(q, id).await?.map(|b| b.len() as u64)) })
    }

    fn find<'a>(&'a self, q: &'a QueueId, end: End) -> BackendFuture<'a, Option<UintN>> {
        let files = self.files.lock().unwrap();
        let mut ids = files
            .keys()
            .filter(|(k, _)| *k == q.to_string())
            .map(|(_, id)| id);
        let found = match end {
            End::Min => ids.next().cloned(),
            End::Max => ids.next_back().cloned(),
        };
        Box::pin(async move { Ok(found) })
    }
}

#[derive(Default)]
struct Recorded(Mutex<Vec<SystemEvent>>);

impl SystemEvents for Recorded {
    fn emit(&self, event: SystemEvent) {
        self.0.lock().unwrap().push(event);
    }
}

#[tokio::test]
async fn a_file_moves_to_the_next_layer_once_it_accepts_it() {
    let temp = tempfile::TempDir::new().unwrap();
    let fs = normfs_fs::Fs::new(normfs_fs::FsConfig::default()).unwrap();
    let usage = Arc::new(DiskUsage::default());
    let local: Arc<dyn Backend> = Arc::new(local_store(fs, temp.path(), false, usage));
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let file_id = UintN::from(1u64);
    let data = Bytes::from_static(b"a store file");
    local
        .put(&queue, &file_id, Body::Runs(vec![data.clone()]))
        .await
        .unwrap();

    let remote = Arc::new(Memory::default());
    *remote.refuse.lock().unwrap() = 1;
    let recorded = Arc::new(Recorded::default());
    let events: events::EventSink = recorded.clone();
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events,
    )
    .await;

    for _ in 0..500 {
        if offloader.get_latest_offloaded_id().await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        offloader.get_latest_offloaded_id().await,
        Some(file_id.clone())
    );
    assert_eq!(remote.get(&queue, &file_id).await.unwrap(), Some(data));

    let recorded = recorded.0.lock().unwrap();
    assert!(matches!(
        recorded.first(),
        Some(SystemEvent::UploadFailed {
            failure: UploadFailure::Status(503),
            ..
        })
    ));
}

#[tokio::test]
async fn a_file_kept_by_a_put_that_failed_is_reported_landed() {
    let temp = tempfile::TempDir::new().unwrap();
    let crypto = CryptoContext::open(temp.path()).unwrap();
    let fs = normfs_fs::Fs::new(normfs_fs::FsConfig::default()).unwrap();
    let usage = Arc::new(DiskUsage::default());
    let local: Arc<dyn Backend> =
        Arc::new(local_store(fs, temp.path().join("store"), false, usage));
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let file_id = UintN::from(7u64);
    let file = store_file::build(
        &queue,
        &file_id,
        CompressionType::Zstd,
        EncryptionType::Aes,
        UintN::from(70u64),
        UintN::from(3u64),
        &Bytes::from_static(b"entries"),
        &crypto,
    )
    .unwrap();
    local
        .put(&queue, &file_id, Body::Runs(vec![file.to_bytes()]))
        .await
        .unwrap();

    let remote = Arc::new(Memory::default());
    *remote.lose.lock().unwrap() = 1;
    let recorded = Arc::new(Recorded::default());
    let events: events::EventSink = recorded.clone();
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote, None, true)),
        None,
        queue.clone(),
        events,
    )
    .await;

    for _ in 0..500 {
        if offloader.get_latest_offloaded_id().await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let landed: Vec<_> = recorded
        .0
        .lock()
        .unwrap()
        .iter()
        .filter_map(|e| match e {
            SystemEvent::FileLanded { file, .. } => Some(file.file_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(landed, vec![file_id]);
}

async fn wait_for(what: &str, mut done: impl AsyncFnMut() -> bool) {
    for _ in 0..1000 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

fn local_layer(temp: &tempfile::TempDir) -> Arc<dyn Backend> {
    let fs = normfs_fs::Fs::new(normfs_fs::FsConfig::default()).unwrap();
    Arc::new(local_store(fs, temp.path(), false, Arc::default()))
}

async fn put(backend: &dyn Backend, queue: &QueueId, id: u64) {
    let data = Bytes::from(format!("store file {id}"));
    backend
        .put(queue, &UintN::from(id), Body::Runs(vec![data]))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_file_landing_before_a_lower_one_holds_the_bound_until_both_moved() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let wal = Arc::new(Memory::default());
    put(wal.as_ref(), &queue, 1).await;
    put(local.as_ref(), &queue, 2).await;

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local.clone(), None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        Some(wal.clone()),
        queue.clone(),
        events::discard(),
    )
    .await;
    offloader.file_landed(UintN::from(2u64));
    wait_for("file 2 in the next layer", async || {
        remote
            .size(&queue, &UintN::from(2u64))
            .await
            .unwrap()
            .is_some()
    })
    .await;
    let bound = offloader.get_latest_offloaded_id().await;
    assert!(
        bound.as_ref().is_none_or(|b| b < &UintN::from(1u64)),
        "{bound:?}"
    );

    put(local.as_ref(), &queue, 1).await;
    wal.files.lock().unwrap().clear();
    offloader.file_landed(UintN::from(1u64));
    wait_for("file 1 in the next layer", async || {
        remote
            .size(&queue, &UintN::from(1u64))
            .await
            .unwrap()
            .is_some()
    })
    .await;
    wait_for("the bound over both files", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(2u64))
    })
    .await;
}

#[tokio::test]
async fn an_id_that_can_no_longer_land_does_not_hold_the_bound() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 1).await;
    put(local.as_ref(), &queue, 3).await;
    let wal = Arc::new(Memory::default());
    put(wal.as_ref(), &queue, 2).await;

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        Some(wal.clone()),
        queue.clone(),
        events::discard(),
    )
    .await;
    wait_for("files 1 and 3 in the next layer", async || {
        remote
            .size(&queue, &UintN::from(3u64))
            .await
            .unwrap()
            .is_some()
            && remote
                .size(&queue, &UintN::from(1u64))
                .await
                .unwrap()
                .is_some()
    })
    .await;
    // File 2 is still in the WAL and may yet land.
    assert_eq!(
        offloader.get_latest_offloaded_id().await,
        Some(UintN::from(1u64))
    );

    // Its WAL file went away without a store file, as an empty one does.
    wal.files.lock().unwrap().clear();
    tokio::time::timeout(Duration::from_secs(10), async {
        while offloader.get_latest_offloaded_id().await != Some(UintN::from(3u64)) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the bound passes an id that can no longer land");
}

/// A backend whose lookups fail while `broken` is set, whose listing fails
/// while `unlisted` is, and whose files in `unreadable` cannot be read.
#[derive(Default)]
struct Flaky {
    inner: Memory,
    broken: std::sync::atomic::AtomicBool,
    unlisted: std::sync::atomic::AtomicBool,
    unreadable: Mutex<std::collections::BTreeSet<UintN>>,
}

impl Flaky {
    fn check(&self) -> Result<(), BackendError> {
        if self.broken.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(BackendError::Io(std::io::Error::other("scan failed")));
        }
        Ok(())
    }

    fn check_file(&self, id: &UintN) -> Result<(), BackendError> {
        self.check()?;
        if self.unreadable.lock().unwrap().contains(id) {
            return Err(BackendError::Io(
                std::io::ErrorKind::PermissionDenied.into(),
            ));
        }
        Ok(())
    }
}

impl Backend for Flaky {
    fn source(&self) -> DataSource {
        DataSource::DiskStore
    }

    fn key(&self, queue: &QueueId, file_id: &UintN) -> String {
        self.inner.key(queue, file_id)
    }

    fn put<'a>(&'a self, q: &'a QueueId, id: &'a UintN, body: Body) -> BackendFuture<'a, ()> {
        self.inner.put(q, id, body)
    }

    fn get<'a>(&'a self, q: &'a QueueId, id: &'a UintN) -> BackendFuture<'a, Option<Bytes>> {
        Box::pin(async move {
            self.check_file(id)?;
            self.inner.get(q, id).await
        })
    }

    fn body<'a>(&'a self, q: &'a QueueId, id: &'a UintN) -> BackendFuture<'a, Option<Body>> {
        Box::pin(async move {
            self.check_file(id)?;
            self.inner.body(q, id).await
        })
    }

    fn get_range<'a>(
        &'a self,
        q: &'a QueueId,
        id: &'a UintN,
        offset: u64,
        len: u64,
    ) -> BackendFuture<'a, Option<Bytes>> {
        Box::pin(async move {
            self.check_file(id)?;
            self.inner.get_range(q, id, offset, len).await
        })
    }

    fn size<'a>(&'a self, q: &'a QueueId, id: &'a UintN) -> BackendFuture<'a, Option<u64>> {
        Box::pin(async move {
            self.check_file(id)?;
            self.inner.size(q, id).await
        })
    }

    fn find<'a>(&'a self, q: &'a QueueId, end: End) -> BackendFuture<'a, Option<UintN>> {
        Box::pin(async move {
            self.check()?;
            self.inner.find(q, end).await
        })
    }

    fn list<'a>(&'a self, q: &'a QueueId) -> BackendFuture<'a, Vec<UintN>> {
        Box::pin(async move {
            self.check()?;
            if self.unlisted.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(BackendError::Io(std::io::Error::other("listing failed")));
            }
            let files = self.inner.files.lock().unwrap();
            Ok(files
                .keys()
                .filter(|(k, _)| *k == q.to_string())
                .map(|(_, id)| id.clone())
                .collect())
        })
    }
}

#[tokio::test]
async fn a_failed_wal_scan_does_not_let_the_bound_pass_a_file_still_there() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let wal = Arc::new(Flaky::default());
    put(wal.as_ref(), &queue, 1).await;
    wal.broken.store(true, std::sync::atomic::Ordering::SeqCst);
    put(local.as_ref(), &queue, 2).await;

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        Some(wal.clone()),
        queue.clone(),
        events::discard(),
    )
    .await;
    offloader.file_landed(UintN::from(2u64));
    wait_for("file 2 in the next layer", async || {
        remote
            .size(&queue, &UintN::from(2u64))
            .await
            .unwrap()
            .is_some()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let bound = offloader.get_latest_offloaded_id().await;
    assert!(
        bound.as_ref().is_none_or(|b| b < &UintN::from(1u64)),
        "the bound reached {bound:?} with file 1 still in the WAL"
    );
}

#[tokio::test]
async fn dropping_an_idle_offloader_ends_its_worker() {
    let temp = tempfile::TempDir::new().unwrap();
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local_layer(&temp), None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue,
        events::discard(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(Arc::strong_count(&remote) > 1);

    drop(offloader);
    wait_for("the worker to let go of the next layer", async || {
        Arc::strong_count(&remote) == 1
    })
    .await;
}

#[tokio::test]
async fn a_file_put_while_the_wal_scan_fails_is_reported_landed_once_it_recovers() {
    let temp = tempfile::TempDir::new().unwrap();
    let crypto = CryptoContext::open(temp.path()).unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let file_id = UintN::from(2u64);
    let file = store_file::build(
        &queue,
        &file_id,
        CompressionType::Zstd,
        EncryptionType::Aes,
        UintN::from(20u64),
        UintN::from(3u64),
        &Bytes::from_static(b"entries"),
        &crypto,
    )
    .unwrap();
    local
        .put(&queue, &file_id, Body::Runs(vec![file.to_bytes()]))
        .await
        .unwrap();
    let wal = Arc::new(Flaky::default());
    wal.broken.store(true, std::sync::atomic::Ordering::SeqCst);

    let remote = Arc::new(Memory::default());
    let recorded = Arc::new(Recorded::default());
    let events: events::EventSink = recorded.clone();
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        Some(wal.clone()),
        queue.clone(),
        events,
    )
    .await;
    wait_for("file 2 in the next layer", async || {
        remote.size(&queue, &file_id).await.unwrap().is_some()
    })
    .await;

    wal.broken.store(false, std::sync::atomic::Ordering::SeqCst);
    let landed = || -> Vec<_> {
        recorded
            .0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|e| match e {
                SystemEvent::FileLanded {
                    file,
                    landed_through,
                    ..
                } => Some((file.file_id.clone(), landed_through.clone())),
                _ => None,
            })
            .collect()
    };
    wait_for("file 2 reported landed", async || !landed().is_empty()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(landed(), vec![(file_id.clone(), file_id)]);
    drop(offloader);
}

#[tokio::test]
async fn a_file_that_cannot_be_read_for_a_while_is_moved_once_it_can() {
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let local = Arc::new(Flaky::default());
    for id in 1..=3 {
        put(local.as_ref(), &queue, id).await;
    }
    local.unreadable.lock().unwrap().insert(UintN::from(2u64));

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local.clone(), None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events::discard(),
    )
    .await;
    wait_for("file 3 in the next layer", async || {
        remote
            .size(&queue, &UintN::from(3u64))
            .await
            .unwrap()
            .is_some()
    })
    .await;
    assert_eq!(
        offloader.get_latest_offloaded_id().await,
        Some(UintN::from(1u64))
    );

    local.unreadable.lock().unwrap().clear();
    wait_for("the bound over file 3", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(3u64))
    })
    .await;
}

#[tokio::test]
async fn a_put_that_landed_is_reported_after_a_read_error_on_the_next_try() {
    let temp = tempfile::TempDir::new().unwrap();
    let crypto = CryptoContext::open(temp.path()).unwrap();
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let file_id = UintN::from(1u64);
    let file = store_file::build(
        &queue,
        &file_id,
        CompressionType::Zstd,
        EncryptionType::Aes,
        UintN::from(10u64),
        UintN::from(3u64),
        &Bytes::from_static(b"entries"),
        &crypto,
    )
    .unwrap();
    let local = Arc::new(Flaky::default());
    local
        .put(&queue, &file_id, Body::Runs(vec![file.to_bytes()]))
        .await
        .unwrap();

    let remote = Arc::new(Memory::default());
    *remote.lose.lock().unwrap() = 1;
    let recorded = Arc::new(Recorded::default());
    let events: events::EventSink = recorded.clone();
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local.clone(), None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events,
    )
    .await;
    wait_for("the put that failed to keep the file", async || {
        remote.size(&queue, &file_id).await.unwrap().is_some()
    })
    .await;
    local.unreadable.lock().unwrap().insert(file_id.clone());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    local.unreadable.lock().unwrap().clear();

    wait_for("file 1 reported landed", async || {
        recorded
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, SystemEvent::FileLanded { .. }))
    })
    .await;
    drop(offloader);
}

#[tokio::test]
async fn files_far_apart_are_found_without_a_look_at_every_id_between() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let far = 1u64 << 40;
    put(local.as_ref(), &queue, 1).await;
    put(local.as_ref(), &queue, far).await;

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events::discard(),
    )
    .await;
    wait_for("both files in the next layer", async || {
        remote.files.lock().unwrap().len() == 2
    })
    .await;
    wait_for("the bound over the far file", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(far))
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn files_in_a_directory_the_scan_cannot_read_are_moved_once_it_can() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 0xfff).await;
    put(local.as_ref(), &queue, 0x1000).await;
    let shard = queue
        .to_store_path(temp.path(), &UintN::from(0x1000u64))
        .parent()
        .unwrap()
        .to_path_buf();
    let mode = |mode| std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(mode));
    mode(0o000).unwrap();
    if std::fs::read_dir(&shard).is_ok() {
        // Permissions do not stop root.
        mode(0o755).unwrap();
        return;
    }

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events::discard(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    mode(0o755).unwrap();
    wait_for("the bound over file 0x1000", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(0x1000u64))
    })
    .await;
}

#[tokio::test]
async fn a_failing_startup_scan_does_not_stop_files_landed_after_it() {
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let local = Arc::new(Flaky::default());
    put(local.as_ref(), &queue, 1).await;
    put(local.as_ref(), &queue, 2).await;
    local
        .unlisted
        .store(true, std::sync::atomic::Ordering::SeqCst);

    let remote = Arc::new(Memory::default());
    let offloader = QueueOffloader::new(
        Arc::new(Layer::new(local.clone(), None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events::discard(),
    )
    .await;
    put(local.as_ref(), &queue, 3).await;
    offloader.file_landed(UintN::from(3u64));
    wait_for("file 3 in the next layer", async || {
        remote
            .size(&queue, &UintN::from(3u64))
            .await
            .unwrap()
            .is_some()
    })
    .await;
    assert_eq!(offloader.get_latest_offloaded_id().await, None);

    local
        .unlisted
        .store(false, std::sync::atomic::Ordering::SeqCst);
    wait_for("the bound over files 1 to 3", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(3u64))
    })
    .await;
}

struct MoveFailures(Mutex<Vec<String>>);

impl log::Log for MoveFailures {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record) {
        let line = record.args().to_string();
        let per_try = line.starts_with("Failed to move file") || line.starts_with("Uploading file");
        if per_try && line.contains("424242") {
            self.0.lock().unwrap().push(line);
        }
    }

    fn flush(&self) {}
}

static MOVE_FAILURES: MoveFailures = MoveFailures(Mutex::new(Vec::new()));

#[tokio::test(start_paused = true)]
async fn a_put_that_keeps_failing_is_logged_on_tries_1_2_4_8() {
    let _ = log::set_logger(&MOVE_FAILURES);
    log::set_max_level(log::LevelFilter::Info);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let local = Arc::new(Flaky::default());
    put(local.as_ref(), &queue, 424242).await;

    let remote = Arc::new(Memory::default());
    *remote.refuse.lock().unwrap() = u32::MAX;
    let recorded = Arc::new(Recorded::default());
    let events: events::EventSink = recorded.clone();
    let _offloader = QueueOffloader::new(
        Arc::new(Layer::new(local, None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue,
        events,
    )
    .await;
    wait_for("nine failed puts", async || {
        *remote.refuse.lock().unwrap() <= u32::MAX - 9
    })
    .await;

    assert_eq!(MOVE_FAILURES.0.lock().unwrap().len(), 4);
    let failed = recorded
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|e| matches!(e, SystemEvent::UploadFailed { .. }))
        .count();
    assert_eq!(failed, 4);
}

fn first_op(remote: &Memory, id: u64) -> Option<&'static str> {
    let id = UintN::from(id);
    remote
        .ops
        .lock()
        .unwrap()
        .iter()
        .find(|(op_id, _)| *op_id == id)
        .map(|(_, op)| *op)
}

async fn moved(remote: &Memory, queue: &QueueId, id: u64) {
    wait_for("the file in the next layer", async || {
        remote
            .files
            .lock()
            .unwrap()
            .contains_key(&(queue.to_string(), UintN::from(id)))
    })
    .await;
}

async fn offloader_over(
    local: &Arc<dyn Backend>,
    remote: &Arc<Memory>,
    queue: &QueueId,
) -> QueueOffloader {
    QueueOffloader::new(
        Arc::new(Layer::new(local.clone(), None, false)),
        Arc::new(Layer::new(remote.clone(), None, true)),
        None,
        queue.clone(),
        events::discard(),
    )
    .await
}

#[tokio::test]
async fn a_file_newer_than_the_disk_at_start_is_put_without_a_look_first() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 1).await;
    let remote = Arc::new(Memory::default());
    let offloader = offloader_over(&local, &remote, &queue).await;
    put(local.as_ref(), &queue, 2).await;
    offloader.file_landed(UintN::from(2u64));
    moved(&remote, &queue, 1).await;
    moved(&remote, &queue, 2).await;
    assert_eq!(first_op(&remote, 1), Some("size"));
    assert_eq!(first_op(&remote, 2), Some("put"));
}

#[tokio::test]
async fn the_first_file_of_an_empty_queue_is_put_without_a_look_first() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    let remote = Arc::new(Memory::default());
    let offloader = offloader_over(&local, &remote, &queue).await;
    put(local.as_ref(), &queue, 1).await;
    offloader.file_landed(UintN::from(1u64));
    moved(&remote, &queue, 1).await;
    assert_eq!(first_op(&remote, 1), Some("put"));
}

#[tokio::test]
async fn a_file_on_disk_at_start_is_looked_up_even_when_reported_again() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 1).await;
    let remote = Arc::new(Memory::default());
    let offloader = offloader_over(&local, &remote, &queue).await;
    // As a WAL an earlier life left behind, migrated again.
    offloader.file_landed(UintN::from(1u64));
    moved(&remote, &queue, 1).await;
    assert_eq!(first_op(&remote, 1), Some("size"));
}

#[tokio::test]
async fn a_retry_looks_whether_the_failed_put_landed() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 1).await;
    let remote = Arc::new(Memory::default());
    remote.files.lock().unwrap().insert(
        (queue.to_string(), UintN::from(1u64)),
        Bytes::from("store file 1"),
    );
    *remote.lose.lock().unwrap() = 1;
    let offloader = offloader_over(&local, &remote, &queue).await;
    put(local.as_ref(), &queue, 2).await;
    offloader.file_landed(UintN::from(2u64));
    wait_for("the bound over file 2", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(2u64))
    })
    .await;
    let ops: Vec<_> = remote
        .ops
        .lock()
        .unwrap()
        .iter()
        .filter(|(id, _)| *id == UintN::from(2u64))
        .map(|(_, op)| *op)
        .collect();
    assert_eq!(&ops[..2], ["put", "size"], "{ops:?}");
    assert_eq!(ops.iter().filter(|op| **op == "put").count(), 1, "{ops:?}");
}

fn live_target(remote: &Arc<Memory>) -> Arc<UploadTarget> {
    Arc::new(UploadTarget::new(
        Arc::new(Layer::new(remote.clone(), None, true)),
        UploadFilter::new(&[]).unwrap(),
    ))
}

#[tokio::test]
async fn offload_resumes_on_enable_and_retries_the_current_file_on_its_original_destination() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 1).await;
    let (active, updates) = tokio::sync::watch::channel(None);
    let first = Arc::new(Memory::default());
    *first.refuse.lock().unwrap() = u32::MAX;
    let second = Arc::new(Memory::default());
    let recorded = Arc::new(Recorded::default());
    let offloader = QueueOffloader::follow(
        Arc::new(Layer::new(local.clone(), None, false)),
        updates,
        None,
        queue.clone(),
        recorded.clone(),
    )
    .await;

    assert_eq!(offloader.get_latest_offloaded_id().await, None);
    active.send_replace(Some(live_target(&first)));
    wait_for("the first destination to reject file 1", async || {
        recorded.0.lock().unwrap().iter().any(
            |e| matches!(e, SystemEvent::UploadFailed { file_id, .. } if file_id == &UintN::one()),
        )
    })
    .await;
    assert!(first.get(&queue, &UintN::one()).await.unwrap().is_none());
    active.send_replace(Some(live_target(&second)));
    offloader.file_landed(UintN::one());
    put(local.as_ref(), &queue, 2).await;
    offloader.file_landed(UintN::from(2u64));
    moved(&second, &queue, 2).await;
    assert!(
        offloader
            .get_latest_offloaded_id()
            .await
            .is_none_or(|id| id < UintN::one())
    );
    active.send_replace(None);
    *first.refuse.lock().unwrap() = 0;

    wait_for("both destinations to verify a file", async || {
        offloader.get_latest_offloaded_id().await == Some(UintN::from(2u64))
    })
    .await;
    assert!(first.get(&queue, &UintN::one()).await.unwrap().is_some());
    assert!(
        first
            .get(&queue, &UintN::from(2u64))
            .await
            .unwrap()
            .is_none()
    );
    assert!(second.get(&queue, &UintN::one()).await.unwrap().is_none());
    assert!(
        second
            .get(&queue, &UintN::from(2u64))
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn different_bytes_under_an_existing_key_do_not_advance_the_eviction_bound() {
    let temp = tempfile::TempDir::new().unwrap();
    let local = local_layer(&temp);
    let queue = QueueIdResolver::new("inst").resolve("cam");
    put(local.as_ref(), &queue, 1).await;
    put(local.as_ref(), &queue, 2).await;
    let conflict = Bytes::from_static(b"store file X");
    let remote = Arc::new(Memory::default());
    remote
        .files
        .lock()
        .unwrap()
        .insert((queue.to_string(), UintN::one()), conflict.clone());
    let (active, updates) = tokio::sync::watch::channel(Some(live_target(&remote)));
    let offloader = QueueOffloader::follow(
        Arc::new(Layer::new(local.clone(), None, false)),
        updates,
        None,
        queue.clone(),
        events::discard(),
    )
    .await;

    moved(&remote, &queue, 2).await;
    assert_eq!(
        remote.get(&queue, &UintN::one()).await.unwrap(),
        Some(conflict)
    );
    assert!(
        offloader
            .get_latest_offloaded_id()
            .await
            .is_none_or(|id| id < UintN::one())
    );

    let replacement = Arc::new(Memory::default());
    active.send_replace(Some(live_target(&replacement)));
    moved(&replacement, &queue, 1).await;
    wait_for(
        "the bound after moving the conflicting file elsewhere",
        async || offloader.get_latest_offloaded_id().await == Some(UintN::from(2u64)),
    )
    .await;
}
