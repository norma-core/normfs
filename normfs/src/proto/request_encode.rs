use std::os::raw::c_int;
use std::ptr;

use bytes::Bytes;

use super::ffi::{c_id, c_opt, CBytes, CId};
use super::{EncodeError, Offset};

const NORMFS_REQUEST_ENCODE_OK: c_int = 0;
const NORMFS_REQUEST_ENCODE_ERR_BAD_LENGTH: c_int = 1;

// The structs below mirror the generated ones in c/gremlin/normfs.pb.h. Enum
// fields are C enums, 4 bytes; a negative proto enum goes as its 32-bit pattern.

#[repr(C)]
struct CSetupRequest {
    version: u64,
    mesh_share: c_int,
    size: usize,
}

#[repr(C)]
struct CPingRequest {
    sequence: u64,
    client_timestamp_ns: u64,
    size: usize,
}

#[repr(C)]
struct CWriteRequest {
    write_id: u64,
    queue_id: CBytes,
    packets: *mut CBytes,
    packets_count: usize,
    size: usize,
}

#[repr(C)]
struct COffset {
    id: *const CId,
    r#type: u32,
    size: usize,
}

#[repr(C)]
struct CReadRequest {
    read_id: u64,
    queue_id: CBytes,
    step: u64,
    accept_encodings: *mut u32,
    accept_encodings_count: usize,
    offset: *const COffset,
    limit: u64,
    size: usize,
}

#[repr(C)]
struct CClientRequest {
    setup: *const CSetupRequest,
    ping: *const CPingRequest,
    write: *const CWriteRequest,
    read: *const CReadRequest,
    size: usize,
}

const _: () = assert!(std::mem::size_of::<CSetupRequest>() == 24);
const _: () = assert!(std::mem::size_of::<CPingRequest>() == 24);
const _: () = assert!(std::mem::size_of::<CWriteRequest>() == 48);
const _: () = assert!(std::mem::size_of::<COffset>() == 24);
const _: () = assert!(std::mem::size_of::<CReadRequest>() == 72);
const _: () = assert!(std::mem::size_of::<CClientRequest>() == 40);

unsafe extern "C" {
    fn normfs_request_size(m: *const CClientRequest) -> usize;
    fn normfs_request_encode(m: *const CClientRequest, buf: *mut u8, len: usize) -> c_int;
}

/// What a client asks of the server, borrowed from whoever asks: encoding
/// reads the fields where they are.
#[derive(Clone, Copy, Debug)]
pub enum Request<'a> {
    Setup {
        version: u64,
        mesh_share: super::MeshShare,
    },
    Ping {
        sequence: u64,
        client_timestamp_ns: u64,
    },
    Write {
        write_id: u64,
        queue_id: &'a str,
        packets: &'a [Bytes],
    },
    Read {
        read_id: u64,
        queue_id: &'a str,
        offset: Option<Offset<'a>>,
        /// 0 follows the queue.
        limit: u64,
        step: u64,
        /// As the wire carries them, so a value the schema does not name can be sent.
        accept_encodings: &'a [i32],
    },
}

impl Request<'_> {
    pub fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        let (mut setup, mut ping, mut write, mut read) = (None, None, None, None);
        // Declared here so that what the parts point to outlives the match that fills them.
        let mut offset_id: Option<CId>;
        let mut c_offset: Option<COffset>;
        let mut c_packets: Vec<CBytes>;
        let mut c_encodings: Vec<u32>;
        match *self {
            Request::Setup {
                version,
                mesh_share,
            } => {
                setup = Some(CSetupRequest {
                    version,
                    mesh_share: mesh_share.into(),
                    size: 0,
                });
            }
            Request::Ping {
                sequence,
                client_timestamp_ns,
            } => {
                ping = Some(CPingRequest {
                    sequence,
                    client_timestamp_ns,
                    size: 0,
                });
            }
            Request::Write {
                write_id,
                queue_id,
                packets,
            } => {
                c_packets = packets.iter().map(|p| CBytes::of(p)).collect();
                write = Some(CWriteRequest {
                    write_id,
                    queue_id: CBytes::of(queue_id.as_bytes()),
                    packets: c_packets.as_mut_ptr(),
                    packets_count: c_packets.len(),
                    size: 0,
                });
            }
            Request::Read {
                read_id,
                queue_id,
                offset,
                limit,
                step,
                accept_encodings,
            } => {
                offset_id = offset.and_then(|o| o.id).map(c_id);
                c_offset = offset.map(|o| COffset {
                    id: c_opt(&mut offset_id),
                    r#type: o.r#type as u32,
                    size: 0,
                });
                c_encodings = accept_encodings.iter().map(|&e| e as u32).collect();
                read = Some(CReadRequest {
                    read_id,
                    queue_id: CBytes::of(queue_id.as_bytes()),
                    step,
                    accept_encodings: c_encodings.as_mut_ptr(),
                    accept_encodings_count: c_encodings.len(),
                    offset: c_opt(&mut c_offset),
                    limit,
                    size: 0,
                });
            }
        }
        let mut m = CClientRequest {
            setup: c_opt(&mut setup),
            ping: c_opt(&mut ping),
            write: c_opt(&mut write),
            read: c_opt(&mut read),
            size: 0,
        };
        let m = ptr::from_mut(&mut m).cast_const();

        // SAFETY: m and everything it points to live until the end of this function, the
        // pointers come from mutable borrows so the C may write the _size caches, and the byte
        // ranges are borrowed from self. The C also requires the encoded size to fit in i64,
        // which holds for anything this process can hold in memory.
        let size = unsafe { normfs_request_size(m) };
        // Zeroed rather than set_len: the C contract bounds what is written, not that every
        // byte is.
        let mut out = vec![0u8; size];
        // SAFETY: as above, and nothing m reaches changed since normfs_request_size, as the C
        // requires; out is size bytes, the length the C is told.
        let status = unsafe { normfs_request_encode(m, out.as_mut_ptr(), size) };
        match status {
            NORMFS_REQUEST_ENCODE_OK => Ok(out),
            NORMFS_REQUEST_ENCODE_ERR_BAD_LENGTH => Err(EncodeError::BadLength),
            other => Err(EncodeError::UnknownStatus(other)),
        }
    }
}
