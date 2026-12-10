use bytes::Bytes;
use normfs_time::Stamp;
use normfs_types::events::{
    self, EventSink, EvictionBlock, FileFacts, SystemEvent, SystemEvents, UploadFailure,
};
use normfs_types::{CompressionType, EncryptionType, QueueId};
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use uintn::UintN;

use crate::proto::event::{
    self, CDiskCleanupBlocked, CDiskFileDeleted, CEvent, CFile, CFollowerDropped, CInCloud,
    CMemoryWait, CQueueState, CSentUncompressed, CStamp, CUploadFailed,
};
use crate::proto::ffi::{c_id, CBytes, CId};
use crate::proto::system as pb;
use crate::proto::EncodeError;
use crate::{Persist, Placer, PoolKind, QueueConfig};

/// Where NormFS records its own work, relative to the instance.
pub const SYSTEM_QUEUE: &str = "normfs/system";

/// Events waiting for the writer. Past this they are dropped and counted, so
/// the memory the system queue takes is fixed whatever the write path does.
const BACKLOG: usize = 1024;

/// Error text from a client library can be arbitrarily long.
const MAX_MESSAGE: usize = 512;

/// Lets the writer finish what is queued on close, but not wait out a stall.
const DRAIN_ON_CLOSE: Duration = Duration::from_secs(5);

/// The system queue keeps its files on the local disk whatever the rules say,
/// and sends them to the bucket only from there. A cloud-only system queue
/// would make start-up wait for the bucket, and would lose its own record of
/// an outage during the outage. An instance that keeps nothing on disk keeps
/// this queue in memory too.
pub(crate) fn queue_config(default: &QueueConfig, cloud: bool) -> QueueConfig {
    let persist = if default.persist.is_memory() {
        Persist::MEMORY
    } else {
        Persist {
            wal: false,
            store: true,
            cloud,
        }
    };
    QueueConfig {
        pool: PoolKind::Passive,
        persist,
        ..*default
    }
}

pub(crate) struct Stamped {
    stamp: Stamp,
    event: SystemEvent,
}

/// The emitting side, handed to every component as an [`EventSink`].
pub(crate) struct SystemQueue {
    queue: QueueId,
    tx: mpsc::Sender<Stamped>,
    dropped: AtomicU64,
}

impl SystemQueue {
    pub(crate) fn new(queue: QueueId) -> (Arc<Self>, mpsc::Receiver<Stamped>) {
        let (tx, rx) = mpsc::channel(BACKLOG);
        let queue = Arc::new(Self {
            queue,
            tx,
            dropped: AtomicU64::new(0),
        });
        (queue, rx)
    }

    pub(crate) fn queue(&self) -> &QueueId {
        &self.queue
    }

    pub(crate) fn sink(self: &Arc<Self>) -> EventSink {
        self.clone()
    }

    fn count_dropped(&self, n: u64) {
        self.dropped.fetch_add(n, Ordering::Relaxed);
    }

    /// Takes the drop count into the record. A record that is not written,
    /// or that the encoder refused, gives it back, plus one for itself.
    fn encode(&self, stamped: Stamped) -> (Option<Bytes>, u64) {
        let dropped_before = self.dropped.swap(0, Ordering::Relaxed);
        let record = match encode_event(stamped.stamp, dropped_before, &stamped.event) {
            Ok(record) => Some(Bytes::from(record)),
            Err(e) => {
                log::warn!(target: "normfs", "System event not encoded: {}", e);
                None
            }
        };
        (record, dropped_before)
    }
}

impl SystemEvents for SystemQueue {
    fn emit(&self, event: SystemEvent) {
        // Recording the system queue's own files would feed back into it.
        if event.queue() == &self.queue {
            return;
        }
        let stamped = Stamped {
            stamp: Stamp::now(),
            event,
        };
        if self.tx.try_send(stamped).is_err() {
            self.count_dropped(1);
        }
    }
}

/// Moves events from the backlog into the queue, one at a time.
pub(crate) struct Writer {
    task: std::sync::Mutex<Option<JoinHandle<()>>>,
    stop: Arc<Notify>,
}

impl Writer {
    pub(crate) fn idle() -> Self {
        Self {
            task: std::sync::Mutex::new(None),
            stop: Arc::new(Notify::new()),
        }
    }

    /// Once the system queue is started: until then there is nowhere to put
    /// an event, and the backlog holds them.
    pub(crate) fn run(
        &self,
        system: Arc<SystemQueue>,
        mut rx: mpsc::Receiver<Stamped>,
        max_record: usize,
        placer: Placer,
    ) {
        let stopped = self.stop.clone();
        let task = tokio::spawn(async move {
            let write = async |stamped: Stamped| {
                let (record, dropped_before) = system.encode(stamped);
                let written = match record {
                    Some(record) if record.len() <= max_record => {
                        placer.append(system.queue(), record).await.is_some()
                    }
                    _ => false,
                };
                if !written {
                    system.count_dropped(dropped_before + 1);
                }
            };
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.notified() => {
                        while let Ok(stamped) = rx.try_recv() {
                            write(stamped).await;
                        }
                        return;
                    }
                    stamped = rx.recv() => match stamped {
                        Some(stamped) => write(stamped).await,
                        None => return,
                    },
                }
            }
        });
        *self.task.lock().unwrap() = Some(task);
    }

    pub(crate) async fn stop(&self) {
        let Some(mut task) = self.task.lock().unwrap().take() else {
            return;
        };
        self.stop.notify_one();
        if tokio::time::timeout(DRAIN_ON_CLOSE, &mut task)
            .await
            .is_err()
        {
            log::warn!(target: "normfs",
                "system queue writer did not drain within {DRAIN_ON_CLOSE:?}; the rest is dropped");
            task.abort();
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut().unwrap().take() {
            task.abort();
        }
    }
}

fn millis(d: Duration) -> u64 {
    d.as_millis().min(u64::MAX as u128) as u64
}

fn truncated(message: &str) -> &str {
    let mut end = message.len().min(MAX_MESSAGE);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    &message[..end]
}

fn compression(c: CompressionType) -> pb::Compression {
    match c {
        CompressionType::None => pb::Compression::CNone,
        CompressionType::Gzip => pb::Compression::CGzip,
        CompressionType::Xz => pb::Compression::CXz,
        CompressionType::Zstd => pb::Compression::CZstd,
    }
}

fn encryption(e: EncryptionType) -> pb::Encryption {
    match e {
        EncryptionType::None => pb::Encryption::ENone,
        EncryptionType::Aes => pb::Encryption::EAes,
    }
}

/// An id as the encoder takes it, with the bytes it points into.
struct IdArg {
    _raw: Bytes,
    c: CId,
}

impl IdArg {
    fn of(value: &UintN) -> Self {
        let raw = value.value_to_bytes();
        IdArg {
            c: c_id(&raw),
            _raw: raw,
        }
    }

    fn ptr(&mut self) -> *const CId {
        ptr::from_mut(&mut self.c).cast_const()
    }
}

fn opt_ptr(id: &mut Option<IdArg>) -> *const CId {
    id.as_mut().map_or(ptr::null(), IdArg::ptr)
}

fn file(f: &FileFacts, file_id: &mut IdArg, first_id: &mut IdArg) -> CFile {
    CFile {
        file_id: file_id.ptr(),
        first_id: first_id.ptr(),
        num_entries: f.num_entries.to_u64().unwrap_or(u64::MAX),
        file_bytes: f.file_bytes,
        raw_bytes: f.raw_bytes.unwrap_or(0),
        compression: compression(f.compression) as u32,
        encryption: encryption(f.encryption) as u32,
        content_signature: CBytes::of(&f.content_signature),
        signature_type: match f.signature_type {
            normfs_types::SigningKeyType::Ed25519 => pb::SignatureType::StEd25519,
            normfs_types::SigningKeyType::MlDsa65 => pb::SignatureType::StMlDsa65,
        } as u32,
        authentication_version: f.authentication_version,
        size: 0,
    }
}

/// Fills the generated structs from the event where it lies and encodes
/// them; only ids are written out first, as the wire carries them as bytes.
pub(crate) fn encode_event(
    stamp: Stamp,
    dropped_before: u64,
    event: &SystemEvent,
) -> Result<Vec<u8>, EncodeError> {
    use pb::EventType as T;
    let queue = event.queue().to_string();
    let mut stamp = CStamp {
        monotonic_stamp_ns: stamp.monotonic_stamp_ns,
        local_stamp_ns: stamp.local_stamp_ns,
        app_start_id: stamp.app_start_id,
        size: 0,
    };
    let mut m = CEvent {
        stamp: ptr::from_mut(&mut stamp).cast_const(),
        r#type: 0,
        dropped_before,
        queue: CBytes::of(queue.as_bytes()),
        file: ptr::null(),
        in_cloud: ptr::null(),
        upload_failed: ptr::null(),
        disk_file_deleted: ptr::null(),
        disk_cleanup_blocked: ptr::null(),
        memory_wait: ptr::null(),
        queue_state: ptr::null(),
        sent_uncompressed: ptr::null(),
        follower_dropped: ptr::null(),
        size: 0,
    };
    // Declared here so that what m points to outlives the match that fills it.
    let (mut id_a, mut id_b, mut id_c): (IdArg, IdArg, IdArg);
    let mut id_opt: Option<IdArg>;
    let mut c_file: CFile;
    let mut c_in_cloud: CInCloud;
    let mut c_failed: CUploadFailed;
    let mut c_deleted: CDiskFileDeleted;
    let mut c_blocked: CDiskCleanupBlocked;
    let mut c_wait: CMemoryWait;
    let mut c_state: CQueueState;
    let mut c_sent: CSentUncompressed;
    let mut c_dropped: CFollowerDropped;
    let kind = match event {
        SystemEvent::FileStored(f) => {
            (id_a, id_b) = (IdArg::of(&f.file_id), IdArg::of(&f.first_id));
            c_file = file(f, &mut id_a, &mut id_b);
            m.file = ptr::from_mut(&mut c_file).cast_const();
            T::EtFileOnDisk
        }
        SystemEvent::FileLanded {
            file: f,
            key,
            took,
            landed_through,
        } => {
            (id_a, id_b) = (IdArg::of(&f.file_id), IdArg::of(&f.first_id));
            c_file = file(f, &mut id_a, &mut id_b);
            id_c = IdArg::of(landed_through);
            c_in_cloud = CInCloud {
                key: CBytes::of(key.as_bytes()),
                upload_ms: millis(*took),
                in_cloud_through: id_c.ptr(),
                size: 0,
            };
            m.file = ptr::from_mut(&mut c_file).cast_const();
            m.in_cloud = ptr::from_mut(&mut c_in_cloud).cast_const();
            T::EtFileInCloud
        }
        SystemEvent::UploadFailed {
            file_id,
            failure,
            message,
            ..
        } => {
            id_a = IdArg::of(file_id);
            c_failed = CUploadFailed {
                file_id: id_a.ptr(),
                reason: 0,
                http_status: 0,
                local_bytes: 0,
                remote_bytes: 0,
                error: CBytes::of(truncated(message).as_bytes()),
                size: 0,
            };
            let reason = match *failure {
                UploadFailure::Network => pb::UploadFailure::UfNetwork,
                UploadFailure::Status(status) => {
                    c_failed.http_status = u32::from(status);
                    pb::UploadFailure::UfHttpStatus
                }
                UploadFailure::Missing => pb::UploadFailure::UfMissing,
                UploadFailure::SizeMismatch { local, remote } => {
                    c_failed.local_bytes = local;
                    c_failed.remote_bytes = remote;
                    pb::UploadFailure::UfSizeMismatch
                }
                UploadFailure::LocalRead => pb::UploadFailure::UfLocalRead,
            };
            c_failed.reason = reason as u32;
            m.upload_failed = ptr::from_mut(&mut c_failed).cast_const();
            T::EtCloudUploadFailed
        }
        SystemEvent::FileEvicted {
            kind,
            file_id,
            file_bytes,
            queue_bytes,
            in_cloud,
            ..
        } => {
            id_a = IdArg::of(file_id);
            c_deleted = CDiskFileDeleted {
                kind: match kind {
                    events::FileKind::Wal => pb::FileKind::FkWal,
                    events::FileKind::Store => pb::FileKind::FkStore,
                } as u32,
                file_id: id_a.ptr(),
                bytes: *file_bytes,
                in_cloud: *in_cloud,
                queue_bytes: *queue_bytes,
                size: 0,
            };
            m.disk_file_deleted = ptr::from_mut(&mut c_deleted).cast_const();
            T::EtDiskFileDeleted
        }
        SystemEvent::EvictionBlocked {
            reason,
            held_at,
            queue_bytes,
            limit_bytes,
            ..
        } => {
            id_opt = held_at.as_ref().map(IdArg::of);
            c_blocked = CDiskCleanupBlocked {
                reason: match reason {
                    EvictionBlock::NotOffloaded => pb::CleanupBlock::CbNotInCloud,
                    EvictionBlock::DeleteFailed => pb::CleanupBlock::CbDeleteFailed,
                    EvictionBlock::NothingFound => pb::CleanupBlock::CbNothingToFind,
                } as u32,
                held_at: opt_ptr(&mut id_opt),
                queue_bytes: *queue_bytes,
                limit_bytes: *limit_bytes,
                size: 0,
            };
            m.disk_cleanup_blocked = ptr::from_mut(&mut c_blocked).cast_const();
            T::EtDiskCleanupBlocked
        }
        SystemEvent::PoolStalled {
            waits,
            stalled_for,
            resumed,
            ..
        } => {
            c_wait = CMemoryWait {
                waits: *waits,
                waiting_ms: millis(*stalled_for),
                resumed: *resumed,
                size: 0,
            };
            m.memory_wait = ptr::from_mut(&mut c_wait).cast_const();
            T::EtQueueWaitingForMemory
        }
        SystemEvent::QueueStarted {
            readonly,
            wal,
            store,
            cloud,
            last_id,
            ..
        } => {
            id_opt = last_id.as_ref().map(IdArg::of);
            c_state = CQueueState {
                last_id: opt_ptr(&mut id_opt),
                readonly: *readonly,
                wal: *wal,
                store: *store,
                cloud: *cloud,
                size: 0,
            };
            m.queue_state = ptr::from_mut(&mut c_state).cast_const();
            T::EtQueueOpened
        }
        SystemEvent::QueueClosed { last_id, .. } => {
            id_opt = last_id.as_ref().map(IdArg::of);
            c_state = CQueueState {
                last_id: opt_ptr(&mut id_opt),
                readonly: false,
                wal: false,
                store: false,
                cloud: false,
                size: 0,
            };
            m.queue_state = ptr::from_mut(&mut c_state).cast_const();
            T::EtQueueClosed
        }
        SystemEvent::SentUncompressed { entries, bytes, .. } => {
            c_sent = CSentUncompressed {
                entries: *entries,
                bytes: *bytes,
                size: 0,
            };
            m.sent_uncompressed = ptr::from_mut(&mut c_sent).cast_const();
            T::EtSentUncompressed
        }
        SystemEvent::FollowerDropped { first_missed, .. } => {
            id_a = IdArg::of(first_missed);
            c_dropped = CFollowerDropped {
                first_missed: id_a.ptr(),
                size: 0,
            };
            m.follower_dropped = ptr::from_mut(&mut c_dropped).cast_const();
            T::EtFollowerDropped
        }
    };
    m.r#type = kind as u32;
    // SAFETY: m, the stamp and queue it points to, and the part the match linked with its ids
    // and bytes are locals of this function or borrowed from event, and live until it
    // returns; every pointer comes from a mutable borrow.
    unsafe { event::encode(ptr::from_mut(&mut m).cast_const()) }
}

#[cfg(test)]
#[path = "system_test.rs"]
mod system_test;
