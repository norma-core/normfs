//! The events of `proto/normfs_system.proto`, as the system queue records them.

use bytes::Bytes;

use super::event::{
    self, DDiskCleanupBlocked, DDiskFileDeleted, DEvent, DFile, DFollowerDropped, DId, DInCloud,
    DQueueState, DUploadFailed,
};
use super::{DecodeError, Stamp};

/// A record of the system queue: its bytes, and where the decoder found each
/// field in them. Ids, keys and signatures are read out of those bytes, not
/// copied.
#[derive(Debug)]
pub struct Event {
    buf: Bytes,
    c: DEvent,
}

fn id(buf: &Bytes, id: &DId) -> Option<Bytes> {
    (id.present != 0).then(|| id.raw.bytes(buf))
}

/// Reads an enum field as its enum, the default for a value the schema does
/// not name, with the value as sent beside it.
macro_rules! enum_field {
    ($field:ident, $value:ident, $en:ty) => {
        pub fn $field(&self) -> $en {
            <$en>::try_from(self.$value()).unwrap_or_default()
        }

        pub fn $value(&self) -> i32 {
            self.c.$field as i32
        }
    };
}

macro_rules! part {
    ($name:ident, $c:ty) => {
        #[derive(Clone, Copy, Debug)]
        pub struct $name<'a> {
            buf: &'a Bytes,
            c: &'a $c,
        }
    };
}

macro_rules! part_of {
    ($field:ident, $name:ident) => {
        pub fn $field(&self) -> Option<$name<'_>> {
            (self.c.$field.present != 0).then_some($name {
                buf: &self.buf,
                c: &self.c.$field,
            })
        }
    };
}

part!(File, DFile);
part!(InCloud, DInCloud);
part!(UploadFailed, DUploadFailed);
part!(DiskFileDeleted, DDiskFileDeleted);
part!(DiskCleanupBlocked, DDiskCleanupBlocked);
part!(QueueState, DQueueState);
part!(FollowerDropped, DFollowerDropped);

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct MemoryWait {
    pub waits: u64,
    pub waiting_ms: u64,
    pub resumed: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct SentUncompressed {
    pub entries: u64,
    pub bytes: u64,
}

impl Event {
    /// Strict where protobuf is lenient: see [`DecodeError::Repeated`].
    pub fn decode(buf: Bytes) -> Result<Self, DecodeError> {
        let c = event::decode(&buf)?;
        Ok(Event { buf, c })
    }

    pub fn stamp(&self) -> Option<Stamp> {
        let stamp = &self.c.stamp;
        (stamp.present != 0).then_some(Stamp {
            monotonic_stamp_ns: stamp.monotonic_stamp_ns,
            local_stamp_ns: stamp.local_stamp_ns,
            app_start_id: stamp.app_start_id,
        })
    }

    enum_field!(r#type, type_value, EventType);

    /// Emission never waits, so events dropped since the previous record are
    /// counted instead.
    pub fn dropped_before(&self) -> u64 {
        self.c.dropped_before
    }

    pub fn queue(&self) -> &str {
        self.c.queue.str(&self.buf)
    }

    // Set on ET_FILE_ON_DISK and ET_FILE_IN_CLOUD.
    part_of!(file, File);
    part_of!(in_cloud, InCloud);
    part_of!(upload_failed, UploadFailed);
    part_of!(disk_file_deleted, DiskFileDeleted);
    part_of!(disk_cleanup_blocked, DiskCleanupBlocked);
    part_of!(queue_state, QueueState);
    part_of!(follower_dropped, FollowerDropped);

    pub fn memory_wait(&self) -> Option<MemoryWait> {
        let wait = &self.c.memory_wait;
        (wait.present != 0).then_some(MemoryWait {
            waits: wait.waits,
            waiting_ms: wait.waiting_ms,
            resumed: wait.resumed != 0,
        })
    }

    pub fn sent_uncompressed(&self) -> Option<SentUncompressed> {
        let sent = &self.c.sent_uncompressed;
        (sent.present != 0).then_some(SentUncompressed {
            entries: sent.entries,
            bytes: sent.bytes,
        })
    }
}

impl File<'_> {
    pub fn file_id(&self) -> Option<Bytes> {
        id(self.buf, &self.c.file_id)
    }

    /// The file holds ids first_id .. first_id + num_entries - 1.
    pub fn first_id(&self) -> Option<Bytes> {
        id(self.buf, &self.c.first_id)
    }

    pub fn num_entries(&self) -> u64 {
        self.c.num_entries
    }

    pub fn file_bytes(&self) -> u64 {
        self.c.file_bytes
    }

    /// WAL bytes before compression; 0 when not known.
    pub fn raw_bytes(&self) -> u64 {
        self.c.raw_bytes
    }

    enum_field!(compression, compression_value, Compression);
    enum_field!(encryption, encryption_value, Encryption);

    pub fn content_signature(&self) -> Bytes {
        self.c.content_signature.bytes(self.buf)
    }

    enum_field!(signature_type, signature_type_value, SignatureType);

    pub fn authentication_version(&self) -> u64 {
        self.c.authentication_version
    }
}

impl<'a> InCloud<'a> {
    pub fn key(&self) -> &'a str {
        self.c.key.str(self.buf)
    }

    pub fn upload_ms(&self) -> u64 {
        self.c.upload_ms
    }

    /// Every file of the queue up to this id is in the cloud, so local copies
    /// up to it may be deleted.
    pub fn in_cloud_through(&self) -> Option<Bytes> {
        id(self.buf, &self.c.in_cloud_through)
    }
}

impl<'a> UploadFailed<'a> {
    pub fn file_id(&self) -> Option<Bytes> {
        id(self.buf, &self.c.file_id)
    }

    enum_field!(reason, reason_value, UploadFailure);

    pub fn http_status(&self) -> u32 {
        self.c.http_status as u32
    }

    pub fn local_bytes(&self) -> u64 {
        self.c.local_bytes
    }

    pub fn remote_bytes(&self) -> u64 {
        self.c.remote_bytes
    }

    pub fn error(&self) -> &'a str {
        self.c.error.str(self.buf)
    }
}

impl DiskFileDeleted<'_> {
    enum_field!(kind, kind_value, FileKind);

    pub fn file_id(&self) -> Option<Bytes> {
        id(self.buf, &self.c.file_id)
    }

    pub fn bytes(&self) -> u64 {
        self.c.bytes
    }

    /// The file was in the cloud when it was deleted locally.
    pub fn in_cloud(&self) -> bool {
        self.c.in_cloud != 0
    }

    /// The queue's bytes on disk after the deletion.
    pub fn queue_bytes(&self) -> u64 {
        self.c.queue_bytes
    }
}

impl DiskCleanupBlocked<'_> {
    enum_field!(reason, reason_value, CleanupBlock);

    /// The file cleanup stopped at.
    pub fn held_at(&self) -> Option<Bytes> {
        id(self.buf, &self.c.held_at)
    }

    pub fn queue_bytes(&self) -> u64 {
        self.c.queue_bytes
    }

    pub fn limit_bytes(&self) -> u64 {
        self.c.limit_bytes
    }
}

impl QueueState<'_> {
    pub fn last_id(&self) -> Option<Bytes> {
        id(self.buf, &self.c.last_id)
    }

    pub fn readonly(&self) -> bool {
        self.c.readonly != 0
    }

    pub fn wal(&self) -> bool {
        self.c.wal != 0
    }

    pub fn store(&self) -> bool {
        self.c.store != 0
    }

    pub fn cloud(&self) -> bool {
        self.c.cloud != 0
    }
}

impl FollowerDropped<'_> {
    /// The first entry the follower did not get.
    pub fn first_missed(&self) -> Option<Bytes> {
        id(self.buf, &self.c.first_missed)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum EventType {
    /// The store file is on the local disk: written, synced and renamed into
    /// the queue's store directory. Set: file.
    EtFileOnDisk = 0,
    /// The store file is in the bucket and its size was read back, so readers
    /// can fetch it from there. Set: file, in_cloud.
    EtFileInCloud = 1,
    /// One upload attempt failed; it is retried every second. Set:
    /// upload_failed.
    EtCloudUploadFailed = 2,
    /// The disk monitor deleted a local file to keep the queue under its limit.
    /// Set: disk_file_deleted.
    EtDiskFileDeleted = 3,
    /// The queue is over its disk limit but the next file may not be deleted.
    /// Set: disk_cleanup_blocked.
    EtDiskCleanupBlocked = 4,
    /// Appenders of the queue are waiting for a memory page: files are not
    /// draining it fast enough. Set: memory_wait.
    EtQueueWaitingForMemory = 5,
    /// Set: queue_state.
    EtQueueOpened = 6,
    /// Set: queue_state (last_id).
    EtQueueClosed = 7,
    /// A read sent entries raw to a client that asked for zstd: every
    /// compression slot was taken, or a compression had not finished when the
    /// read backed up. Set: sent_uncompressed.
    EtSentUncompressed = 8,
    /// A follower read too slowly, its channel filled and it was dropped: the
    /// client gets nothing more on that read. Set: follower_dropped.
    EtFollowerDropped = 9,
}
wire_enum!(EventType {
    EtFileOnDisk,
    EtFileInCloud,
    EtCloudUploadFailed,
    EtDiskFileDeleted,
    EtDiskCleanupBlocked,
    EtQueueWaitingForMemory,
    EtQueueOpened,
    EtQueueClosed,
    EtSentUncompressed,
    EtFollowerDropped
});
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum Compression {
    CNone = 0,
    CGzip = 1,
    CXz = 2,
    CZstd = 3,
}
wire_enum!(Compression {
    CNone,
    CGzip,
    CXz,
    CZstd
});
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum Encryption {
    ENone = 0,
    EAes = 1,
}
wire_enum!(Encryption { ENone, EAes });
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum FileKind {
    FkWal = 0,
    FkStore = 1,
}
wire_enum!(FileKind { FkWal, FkStore });
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum UploadFailure {
    UfNetwork = 0,
    UfHttpStatus = 1,
    UfMissing = 2,
    UfSizeMismatch = 3,
    UfLocalRead = 4,
}
wire_enum!(UploadFailure {
    UfNetwork,
    UfHttpStatus,
    UfMissing,
    UfSizeMismatch,
    UfLocalRead
});
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum CleanupBlock {
    /// The next file to delete is not in the cloud yet.
    CbNotInCloud = 0,
    CbDeleteFailed = 1,
    CbNothingToFind = 2,
}
wire_enum!(CleanupBlock {
    CbNotInCloud,
    CbDeleteFailed,
    CbNothingToFind
});
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum SignatureType {
    StUnspecified = 0,
    StEd25519 = 1,
    StMlDsa65 = 2,
}
wire_enum!(SignatureType {
    StUnspecified,
    StEd25519,
    StMlDsa65
});
