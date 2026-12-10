use std::os::raw::c_int;

use super::ffi::{wire_status, CBytes, CId, CSpan};
use super::{DecodeError, EncodeError};

const NORMFS_EVENT_ENCODE_OK: c_int = 0;
const NORMFS_EVENT_ENCODE_ERR_BAD_LENGTH: c_int = 1;

// The structs below mirror the generated ones in c/gremlin/normfs.pb.h and
// normfs_system.pb.h. Enum fields are C enums, 4 bytes; a negative proto enum
// goes as its 32-bit pattern.

#[repr(C)]
pub(crate) struct CStamp {
    pub(crate) monotonic_stamp_ns: u64,
    pub(crate) local_stamp_ns: u64,
    pub(crate) app_start_id: u64,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CFile {
    pub(crate) file_id: *const CId,
    pub(crate) first_id: *const CId,
    pub(crate) num_entries: u64,
    pub(crate) file_bytes: u64,
    pub(crate) raw_bytes: u64,
    pub(crate) compression: u32,
    pub(crate) encryption: u32,
    pub(crate) content_signature: CBytes,
    pub(crate) signature_type: u32,
    pub(crate) authentication_version: u64,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CInCloud {
    pub(crate) key: CBytes,
    pub(crate) upload_ms: u64,
    pub(crate) in_cloud_through: *const CId,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CUploadFailed {
    pub(crate) file_id: *const CId,
    pub(crate) reason: u32,
    pub(crate) http_status: u32,
    pub(crate) local_bytes: u64,
    pub(crate) remote_bytes: u64,
    pub(crate) error: CBytes,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CDiskFileDeleted {
    pub(crate) kind: u32,
    pub(crate) file_id: *const CId,
    pub(crate) bytes: u64,
    pub(crate) in_cloud: bool,
    pub(crate) queue_bytes: u64,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CDiskCleanupBlocked {
    pub(crate) reason: u32,
    pub(crate) held_at: *const CId,
    pub(crate) queue_bytes: u64,
    pub(crate) limit_bytes: u64,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CMemoryWait {
    pub(crate) waits: u64,
    pub(crate) waiting_ms: u64,
    pub(crate) resumed: bool,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CQueueState {
    pub(crate) last_id: *const CId,
    pub(crate) readonly: bool,
    pub(crate) wal: bool,
    pub(crate) store: bool,
    pub(crate) cloud: bool,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CSentUncompressed {
    pub(crate) entries: u64,
    pub(crate) bytes: u64,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CFollowerDropped {
    pub(crate) first_missed: *const CId,
    pub(crate) size: usize,
}

#[repr(C)]
pub(crate) struct CEvent {
    pub(crate) stamp: *const CStamp,
    pub(crate) r#type: u32,
    pub(crate) dropped_before: u64,
    pub(crate) queue: CBytes,
    pub(crate) file: *const CFile,
    pub(crate) in_cloud: *const CInCloud,
    pub(crate) upload_failed: *const CUploadFailed,
    pub(crate) disk_file_deleted: *const CDiskFileDeleted,
    pub(crate) disk_cleanup_blocked: *const CDiskCleanupBlocked,
    pub(crate) memory_wait: *const CMemoryWait,
    pub(crate) queue_state: *const CQueueState,
    pub(crate) sent_uncompressed: *const CSentUncompressed,
    pub(crate) follower_dropped: *const CFollowerDropped,
    pub(crate) size: usize,
}

const _: () = assert!(std::mem::size_of::<CStamp>() == 32);
const _: () = assert!(std::mem::size_of::<CFile>() == 88);
const _: () = assert!(std::mem::size_of::<CInCloud>() == 40);
const _: () = assert!(std::mem::size_of::<CUploadFailed>() == 56);
const _: () = assert!(std::mem::size_of::<CDiskFileDeleted>() == 48);
const _: () = assert!(std::mem::size_of::<CDiskCleanupBlocked>() == 40);
const _: () = assert!(std::mem::size_of::<CMemoryWait>() == 32);
const _: () = assert!(std::mem::size_of::<CQueueState>() == 24);
const _: () = assert!(std::mem::size_of::<CSentUncompressed>() == 24);
const _: () = assert!(std::mem::size_of::<CFollowerDropped>() == 16);
const _: () = assert!(std::mem::size_of::<CEvent>() == 120);

// The structs below mirror the ones in c/include/normfs/event.h.

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DId {
    pub(crate) raw: CSpan,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DStamp {
    pub(crate) monotonic_stamp_ns: u64,
    pub(crate) local_stamp_ns: u64,
    pub(crate) app_start_id: u64,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DFile {
    pub(crate) file_id: DId,
    pub(crate) first_id: DId,
    pub(crate) num_entries: u64,
    pub(crate) file_bytes: u64,
    pub(crate) raw_bytes: u64,
    pub(crate) compression: i64,
    pub(crate) encryption: i64,
    pub(crate) content_signature: CSpan,
    pub(crate) signature_type: i64,
    pub(crate) authentication_version: u64,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DInCloud {
    pub(crate) key: CSpan,
    pub(crate) upload_ms: u64,
    pub(crate) in_cloud_through: DId,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DUploadFailed {
    pub(crate) file_id: DId,
    pub(crate) reason: i64,
    pub(crate) http_status: u64,
    pub(crate) local_bytes: u64,
    pub(crate) remote_bytes: u64,
    pub(crate) error: CSpan,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DDiskFileDeleted {
    pub(crate) kind: i64,
    pub(crate) file_id: DId,
    pub(crate) bytes: u64,
    pub(crate) queue_bytes: u64,
    pub(crate) in_cloud: c_int,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DDiskCleanupBlocked {
    pub(crate) reason: i64,
    pub(crate) held_at: DId,
    pub(crate) queue_bytes: u64,
    pub(crate) limit_bytes: u64,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DMemoryWait {
    pub(crate) waits: u64,
    pub(crate) waiting_ms: u64,
    pub(crate) resumed: c_int,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DQueueState {
    pub(crate) last_id: DId,
    pub(crate) readonly: c_int,
    pub(crate) wal: c_int,
    pub(crate) store: c_int,
    pub(crate) cloud: c_int,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DSentUncompressed {
    pub(crate) entries: u64,
    pub(crate) bytes: u64,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DFollowerDropped {
    pub(crate) first_missed: DId,
    pub(crate) present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
pub(crate) struct DEvent {
    pub(crate) stamp: DStamp,
    pub(crate) r#type: i64,
    pub(crate) dropped_before: u64,
    pub(crate) queue: CSpan,
    pub(crate) file: DFile,
    pub(crate) in_cloud: DInCloud,
    pub(crate) upload_failed: DUploadFailed,
    pub(crate) disk_file_deleted: DDiskFileDeleted,
    pub(crate) disk_cleanup_blocked: DDiskCleanupBlocked,
    pub(crate) memory_wait: DMemoryWait,
    pub(crate) queue_state: DQueueState,
    pub(crate) sent_uncompressed: DSentUncompressed,
    pub(crate) follower_dropped: DFollowerDropped,
}

const _: () = assert!(std::mem::size_of::<DId>() == 24);
const _: () = assert!(std::mem::size_of::<DStamp>() == 32);
const _: () = assert!(std::mem::size_of::<DFile>() == 128);
const _: () = assert!(std::mem::size_of::<DInCloud>() == 56);
const _: () = assert!(std::mem::size_of::<DUploadFailed>() == 80);
const _: () = assert!(std::mem::size_of::<DDiskFileDeleted>() == 56);
const _: () = assert!(std::mem::size_of::<DDiskCleanupBlocked>() == 56);
const _: () = assert!(std::mem::size_of::<DMemoryWait>() == 24);
const _: () = assert!(std::mem::size_of::<DQueueState>() == 48);
const _: () = assert!(std::mem::size_of::<DSentUncompressed>() == 24);
const _: () = assert!(std::mem::size_of::<DFollowerDropped>() == 32);
const _: () = assert!(std::mem::size_of::<DEvent>() == 568);

unsafe extern "C" {
    fn normfs_event_size(m: *const CEvent) -> usize;
    fn normfs_event_encode(m: *const CEvent, buf: *mut u8, len: usize) -> c_int;
    fn normfs_event_decode(buf: *const u8, len: usize, ev: *mut DEvent) -> c_int;
}

/// Encodes the event m points to.
///
/// # Safety
///
/// m and everything it reaches must be live and unaliased for the call, and
/// reached through pointers the C may write a `_size` cache behind.
pub(crate) unsafe fn encode(m: *const CEvent) -> Result<Vec<u8>, EncodeError> {
    // SAFETY: the caller's.
    let size = unsafe { normfs_event_size(m) };
    // Zeroed rather than set_len: nothing proves the C writes every byte.
    let mut out = vec![0u8; size];
    // SAFETY: the caller's, and nothing m reaches changed since normfs_event_size; out is
    // size bytes, the length the C is told.
    let status = unsafe { normfs_event_encode(m, out.as_mut_ptr(), size) };
    match status {
        NORMFS_EVENT_ENCODE_OK => Ok(out),
        NORMFS_EVENT_ENCODE_ERR_BAD_LENGTH => Err(EncodeError::BadLength),
        other => Err(EncodeError::UnknownStatus(other)),
    }
}

impl DId {
    fn checked(&self, buf: &[u8]) -> Result<(), DecodeError> {
        self.raw.checked(buf).map(|_| ())
    }
}

pub(crate) fn decode(buf: &[u8]) -> Result<DEvent, DecodeError> {
    let mut ev = DEvent::default();
    // SAFETY: buf and ev are live and disjoint, and the C writes only *ev.
    wire_status(unsafe { normfs_event_decode(buf.as_ptr(), buf.len(), &mut ev) })?;

    ev.queue.checked_utf8(buf)?;
    ev.file.file_id.checked(buf)?;
    ev.file.first_id.checked(buf)?;
    ev.file.content_signature.checked(buf)?;
    ev.in_cloud.key.checked_utf8(buf)?;
    ev.in_cloud.in_cloud_through.checked(buf)?;
    ev.upload_failed.file_id.checked(buf)?;
    ev.upload_failed.error.checked_utf8(buf)?;
    ev.disk_file_deleted.file_id.checked(buf)?;
    ev.disk_cleanup_blocked.held_at.checked(buf)?;
    ev.queue_state.last_id.checked(buf)?;
    ev.follower_dropped.first_missed.checked(buf)?;
    Ok(ev)
}
