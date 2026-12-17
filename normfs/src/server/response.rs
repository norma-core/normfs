use std::os::raw::c_int;
use std::ptr;

use bytes::Bytes;

use crate::proto::ffi::{c_id, c_opt, CBytes, CId};
pub(crate) use crate::proto::EncodeError as ResponseError;
use crate::proto::{read_response, write_response, Encoding, MeshStatus, PingRequest};

const NORMFS_RESPONSE_OK: c_int = 0;
const NORMFS_RESPONSE_ERR_BAD_LENGTH: c_int = 1;

// The structs below mirror the generated ones in c/gremlin/normfs.pb.h. Enum
// fields are C enums, 4 bytes; a negative proto enum goes as its 32-bit pattern.

#[repr(C)]
struct CSetupResponse {
    version: u64,
    instance_id_bytes: CBytes,
    instance_id: CBytes,
    mesh_peer_id: CBytes,
    mesh_status: c_int,
    mesh_invite: CBytes,
    size: usize,
}

#[repr(C)]
struct CPingRequest {
    sequence: u64,
    client_timestamp_ns: u64,
    size: usize,
}

#[repr(C)]
struct CPingResponse {
    local_stamp_ns: u64,
    monotonic_stamp_ns: u64,
    request: *const CPingRequest,
    size: usize,
}

#[repr(C)]
struct CWriteResponse {
    write_id: u64,
    result: u32,
    ids: *const *const CId,
    ids_count: usize,
    size: usize,
}

#[repr(C)]
struct CReadResponse {
    read_id: u64,
    result: u32,
    id: *const CId,
    data: CBytes,
    data_source: u32,
    encoding: u32,
    size: usize,
}

#[repr(C)]
struct CServerResponse {
    setup: *const CSetupResponse,
    ping: *const CPingResponse,
    write: *const CWriteResponse,
    read: *const CReadResponse,
    size: usize,
}

const _: () = assert!(std::mem::size_of::<CSetupResponse>() == 88);
const _: () = assert!(std::mem::size_of::<CPingRequest>() == 24);
const _: () = assert!(std::mem::size_of::<CPingResponse>() == 32);
const _: () = assert!(std::mem::size_of::<CWriteResponse>() == 40);
const _: () = assert!(std::mem::size_of::<CReadResponse>() == 56);
const _: () = assert!(std::mem::size_of::<CServerResponse>() == 40);

unsafe extern "C" {
    fn normfs_response_size(m: *const CServerResponse) -> usize;
    fn normfs_response_encode(m: *const CServerResponse, buf: *mut u8, len: usize) -> c_int;
}

/// What the server says to a client, borrowed from whoever says it: encoding
/// reads the fields where they are.
// A setup reply can borrow a confidential pairing link.
#[derive(Clone, Copy)]
pub enum Response<'a> {
    Setup {
        version: u64,
        instance_id_bytes: &'a [u8],
        instance_id: &'a str,
        mesh_peer_id: &'a [u8],
        mesh_status: MeshStatus,
        mesh_invite: &'a str,
    },
    Ping {
        local_stamp_ns: u64,
        monotonic_stamp_ns: u64,
        request: Option<PingRequest>,
    },
    Write {
        write_id: u64,
        result: write_response::Result,
        ids: &'a [Bytes],
    },
    Read {
        read_id: u64,
        result: read_response::Result,
        id: Option<&'a [u8]>,
        data: &'a [u8],
        data_source: read_response::DataSource,
        encoding: Encoding,
    },
}

impl Response<'_> {
    /// A read response that carries only its result.
    pub fn read(read_id: u64, result: read_response::Result) -> Self {
        Response::Read {
            read_id,
            result,
            id: None,
            data: &[],
            data_source: read_response::DataSource::DsNone,
            encoding: Encoding::EncNone,
        }
    }

    pub fn is_read(&self) -> bool {
        matches!(self, Response::Read { .. })
    }

    pub fn encode(&self) -> Result<Vec<u8>, ResponseError> {
        self.encode_after(0, u64::MAX)
    }

    /// Encodes with the gremlin writer after headroom zero bytes left for the caller,
    /// refusing before any allocation a response larger than max.
    pub(crate) fn encode_after(&self, headroom: usize, max: u64) -> Result<Vec<u8>, ResponseError> {
        let (mut setup, mut ping, mut write, mut read) = (None, None, None, None);
        // Declared here so that what the parts point to outlives the match that fills them.
        let mut ping_request: Option<CPingRequest>;
        let mut read_id: Option<CId>;
        let mut write_ids: Vec<CId>;
        let write_id_ptrs: Vec<*const CId>;
        match *self {
            Response::Setup {
                version,
                instance_id_bytes,
                instance_id,
                mesh_peer_id,
                mesh_status,
                mesh_invite,
            } => {
                setup = Some(CSetupResponse {
                    version,
                    instance_id_bytes: CBytes::of(instance_id_bytes),
                    instance_id: CBytes::of(instance_id.as_bytes()),
                    mesh_peer_id: CBytes::of(mesh_peer_id),
                    mesh_status: mesh_status.into(),
                    mesh_invite: CBytes::of(mesh_invite.as_bytes()),
                    size: 0,
                });
            }
            Response::Ping {
                local_stamp_ns,
                monotonic_stamp_ns,
                request,
            } => {
                ping_request = request.map(|r| CPingRequest {
                    sequence: r.sequence,
                    client_timestamp_ns: r.client_timestamp_ns,
                    size: 0,
                });
                ping = Some(CPingResponse {
                    local_stamp_ns,
                    monotonic_stamp_ns,
                    request: c_opt(&mut ping_request),
                    size: 0,
                });
            }
            Response::Write {
                write_id,
                result,
                ids,
            } => {
                write_ids = ids.iter().map(|id| c_id(id)).collect();
                write_id_ptrs = write_ids
                    .iter_mut()
                    .map(|id| ptr::from_mut(id).cast_const())
                    .collect();
                write = Some(CWriteResponse {
                    write_id,
                    result: result as u32,
                    ids: write_id_ptrs.as_ptr(),
                    ids_count: write_id_ptrs.len(),
                    size: 0,
                });
            }
            Response::Read {
                read_id: id_of_read,
                result,
                id,
                data,
                data_source,
                encoding,
            } => {
                read_id = id.map(c_id);
                read = Some(CReadResponse {
                    read_id: id_of_read,
                    result: result as u32,
                    id: c_opt(&mut read_id),
                    data: CBytes::of(data),
                    data_source: data_source as u32,
                    encoding: encoding as u32,
                    size: 0,
                });
            }
        }
        let mut m = CServerResponse {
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
        // which holds for any response a frame could carry.
        let size = unsafe { normfs_response_size(m) };
        if size as u64 > max {
            return Err(ResponseError::TooLarge(size));
        }
        // Zeroed rather than set_len: the C contract bounds what is written, not that every
        // byte is.
        let mut out = vec![0u8; headroom + size];
        // SAFETY: as above, and nothing m reaches changed since normfs_response_size, as the C
        // requires; out[headroom ..] is size bytes, the length the C is told.
        let status = unsafe { normfs_response_encode(m, out.as_mut_ptr().add(headroom), size) };
        match status {
            NORMFS_RESPONSE_OK => Ok(out),
            NORMFS_RESPONSE_ERR_BAD_LENGTH => Err(ResponseError::BadLength),
            other => Err(ResponseError::UnknownStatus(other)),
        }
    }
}
