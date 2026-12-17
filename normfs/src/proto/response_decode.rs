use std::os::raw::c_int;

use bytes::Bytes;

use super::ffi::{wire_status, CSpan, NORMFS_WIRE_ERR_NO_SPACE};
use super::{read_response, write_response, DecodeError, Encoding, PingRequest};

const IDS_CAP: usize = 64;

// The structs below mirror the ones in c/include/normfs/response_decode.h.

#[repr(C)]
#[derive(Debug, Default)]
struct CSetup {
    version: u64,
    instance_id_bytes: CSpan,
    instance_id: CSpan,
    mesh_peer_id: CSpan,
    mesh_invite: CSpan,
    mesh_status: c_int,
    present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
struct CPing {
    local_stamp_ns: u64,
    monotonic_stamp_ns: u64,
    request_sequence: u64,
    request_client_timestamp_ns: u64,
    has_request: c_int,
    present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
struct CWrite {
    id: u64,
    result: i64,
    ids: usize,
    present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
struct CRead {
    id: u64,
    result: i64,
    entry_id_raw: CSpan,
    data: CSpan,
    data_source: i64,
    encoding: i64,
    has_entry_id: c_int,
    present: c_int,
}

#[repr(C)]
#[derive(Debug, Default)]
struct CResponse {
    setup: CSetup,
    ping: CPing,
    write: CWrite,
    read: CRead,
}

const _: () = assert!(std::mem::size_of::<CSetup>() == 80);
const _: () = assert!(std::mem::size_of::<CPing>() == 40);
const _: () = assert!(std::mem::size_of::<CWrite>() == 32);
const _: () = assert!(std::mem::size_of::<CRead>() == 72);
const _: () = assert!(std::mem::size_of::<CResponse>() == 224);

unsafe extern "C" {
    fn normfs_response_decode(
        buf: *const u8,
        len: usize,
        resp: *mut CResponse,
        ids: *mut CSpan,
        ids_cap: usize,
    ) -> c_int;
}

fn decode(buf: &[u8], resp: &mut CResponse, ids: &mut [CSpan]) -> c_int {
    // SAFETY: buf, resp and ids are live and disjoint, and the C writes at most ids.len() spans.
    unsafe { normfs_response_decode(buf.as_ptr(), buf.len(), resp, ids.as_mut_ptr(), ids.len()) }
}

/// A response as it arrived: the bytes, and where the decoder found each
/// field in them. Entry data and ids are read out of those bytes, not copied.
pub struct ServerResponse {
    buf: Bytes,
    c: CResponse,
    ids: Vec<CSpan>,
}

#[derive(Clone, Copy)]
pub struct SetupResponse<'a> {
    buf: &'a Bytes,
    c: &'a CSetup,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct PingResponse {
    pub local_stamp_ns: u64,
    pub monotonic_stamp_ns: u64,
    pub request: Option<PingRequest>,
}

#[derive(Clone, Copy)]
pub struct WriteResponse<'a> {
    buf: &'a Bytes,
    c: &'a CWrite,
    ids: &'a [CSpan],
}

#[derive(Clone, Copy)]
pub struct ReadResponse<'a> {
    buf: &'a Bytes,
    c: &'a CRead,
}

// Even a view of a different submessage can share a frame with an invite.
// Debug output contains only offsets and scalar fields.
macro_rules! debug_fields {
    ($ty:ty) => {
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.c.fmt(f)
            }
        }
    };
}
debug_fields!(ServerResponse);
debug_fields!(SetupResponse<'_>);
debug_fields!(WriteResponse<'_>);
debug_fields!(ReadResponse<'_>);

impl ServerResponse {
    /// Strict where protobuf is lenient: see [`DecodeError::Repeated`].
    pub fn decode(buf: Bytes) -> Result<Self, DecodeError> {
        let mut c = CResponse::default();
        let mut ids = [CSpan::default(); IDS_CAP];
        let status = decode(&buf, &mut c, &mut ids);
        let ids = if status == NORMFS_WIRE_ERR_NO_SPACE {
            let mut ids = vec![CSpan::default(); c.write.ids];
            wire_status(decode(&buf, &mut c, &mut ids))?;
            ids
        } else {
            wire_status(status)?;
            ids.get(..c.write.ids).ok_or(DecodeError::NoSpace)?.to_vec()
        };

        c.setup.instance_id_bytes.checked(&buf)?;
        c.setup.instance_id.checked_utf8(&buf)?;
        c.setup.mesh_peer_id.checked(&buf)?;
        c.setup.mesh_invite.checked_utf8(&buf)?;
        for id in &ids {
            id.checked(&buf)?;
        }
        c.read.entry_id_raw.checked(&buf)?;
        c.read.data.checked(&buf)?;
        Ok(ServerResponse { buf, c, ids })
    }

    pub fn setup(&self) -> Option<SetupResponse<'_>> {
        (self.c.setup.present != 0).then_some(SetupResponse {
            buf: &self.buf,
            c: &self.c.setup,
        })
    }

    pub fn ping(&self) -> Option<PingResponse> {
        let ping = &self.c.ping;
        (ping.present != 0).then(|| PingResponse {
            local_stamp_ns: ping.local_stamp_ns,
            monotonic_stamp_ns: ping.monotonic_stamp_ns,
            request: (ping.has_request != 0).then_some(PingRequest {
                sequence: ping.request_sequence,
                client_timestamp_ns: ping.request_client_timestamp_ns,
            }),
        })
    }

    pub fn write(&self) -> Option<WriteResponse<'_>> {
        (self.c.write.present != 0).then_some(WriteResponse {
            buf: &self.buf,
            c: &self.c.write,
            ids: &self.ids,
        })
    }

    pub fn read(&self) -> Option<ReadResponse<'_>> {
        (self.c.read.present != 0).then_some(ReadResponse {
            buf: &self.buf,
            c: &self.c.read,
        })
    }
}

impl<'a> SetupResponse<'a> {
    pub fn version(&self) -> u64 {
        self.c.version
    }

    pub fn instance_id_bytes(&self) -> Bytes {
        self.c.instance_id_bytes.bytes(self.buf)
    }

    pub fn instance_id(&self) -> &'a str {
        self.c.instance_id.str(self.buf)
    }

    /// The server's raw ncmesh NodeId, empty if the server omitted it.
    pub fn mesh_peer_id(&self) -> Bytes {
        self.c.mesh_peer_id.bytes(self.buf)
    }

    /// Permanent private link. Never log or cache it as an ordinary address.
    pub fn mesh_invite(&self) -> &'a str {
        self.c.mesh_invite.str(self.buf)
    }

    /// The listener state is independent of the persistent identity.
    pub fn mesh_status(&self) -> super::MeshStatus {
        super::MeshStatus::try_from(self.c.mesh_status).unwrap_or_default()
    }
}

impl WriteResponse<'_> {
    pub fn write_id(&self) -> u64 {
        self.c.id
    }

    /// Done for a value the schema does not name; `result_value` has it as sent.
    pub fn result(&self) -> write_response::Result {
        write_response::Result::try_from(self.result_value()).unwrap_or_default()
    }

    pub fn result_value(&self) -> i32 {
        self.c.result as i32
    }

    pub fn ids(&self) -> impl ExactSizeIterator<Item = Bytes> + '_ {
        self.ids.iter().map(|span| span.bytes(self.buf))
    }
}

impl ReadResponse<'_> {
    pub fn read_id(&self) -> u64 {
        self.c.id
    }

    /// Start for a value the schema does not name; `result_value` has it as sent.
    pub fn result(&self) -> read_response::Result {
        read_response::Result::try_from(self.result_value()).unwrap_or_default()
    }

    pub fn result_value(&self) -> i32 {
        self.c.result as i32
    }

    pub fn id(&self) -> Option<Bytes> {
        (self.c.has_entry_id != 0).then(|| self.c.entry_id_raw.bytes(self.buf))
    }

    pub fn data(&self) -> Bytes {
        self.c.data.bytes(self.buf)
    }

    pub fn data_source(&self) -> read_response::DataSource {
        read_response::DataSource::try_from(self.data_source_value()).unwrap_or_default()
    }

    pub fn data_source_value(&self) -> i32 {
        self.c.data_source as i32
    }

    pub fn encoding(&self) -> Encoding {
        Encoding::try_from(self.encoding_value()).unwrap_or_default()
    }

    pub fn encoding_value(&self) -> i32 {
        self.c.encoding as i32
    }
}
