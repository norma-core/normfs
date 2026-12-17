use bytes::Bytes;
use std::os::raw::c_int;

use crate::proto::ffi::CSpan;
use crate::proto::{Encoding, OffsetType};

const NORMFS_REQUEST_OK: c_int = 0;
const NORMFS_REQUEST_ERR_TRUNCATED: c_int = 1;
const NORMFS_REQUEST_ERR_OVERFLOW: c_int = 2;
const NORMFS_REQUEST_ERR_BAD_WIRE_TYPE: c_int = 3;
const NORMFS_REQUEST_ERR_BAD_FIELD_NUM: c_int = 4;
const NORMFS_REQUEST_ERR_NO_SPACE: c_int = 5;
const NORMFS_REQUEST_ERR_REPEATED: c_int = 6;

const PACKETS_CAP: usize = 64;
const ENCODINGS_CAP: usize = 8;

pub(crate) use crate::proto::DecodeError as RequestError;

// Mirrors struct normfs_request in c/include/normfs/request.h.
#[repr(C)]
#[derive(Default)]
struct CRequest {
    setup_version: u64,
    ping_sequence: u64,
    ping_client_timestamp_ns: u64,
    write_id: u64,
    write_queue_id: CSpan,
    write_packets: usize,
    read_id: u64,
    read_queue_id: CSpan,
    read_step: u64,
    read_encodings: usize,
    read_offset_id_raw: CSpan,
    read_offset_type: i64,
    read_limit: u64,
    mesh_share: c_int,
    has_setup: c_int,
    has_ping: c_int,
    has_write: c_int,
    has_read: c_int,
    has_read_offset: c_int,
    has_read_offset_id: c_int,
}

const _: () = assert!(std::mem::size_of::<CRequest>() == 160);

unsafe extern "C" {
    fn normfs_request_decode(
        buf: *const u8,
        len: usize,
        req: *mut CRequest,
        packets: *mut CSpan,
        packets_cap: usize,
        encodings: *mut i32,
        encodings_cap: usize,
    ) -> c_int;
}

fn map_status(status: c_int) -> Result<(), RequestError> {
    match status {
        NORMFS_REQUEST_OK => Ok(()),
        NORMFS_REQUEST_ERR_TRUNCATED => Err(RequestError::Truncated),
        NORMFS_REQUEST_ERR_OVERFLOW => Err(RequestError::Overflow),
        NORMFS_REQUEST_ERR_BAD_WIRE_TYPE => Err(RequestError::BadWireType),
        NORMFS_REQUEST_ERR_BAD_FIELD_NUM => Err(RequestError::BadFieldNum),
        NORMFS_REQUEST_ERR_NO_SPACE => Err(RequestError::NoSpace),
        NORMFS_REQUEST_ERR_REPEATED => Err(RequestError::Repeated),
        other => Err(RequestError::UnknownStatus(other)),
    }
}

/// A request as it arrived: the frame, and where the decoder found each field
/// in it. Packets and queue ids are read out of the frame, not copied.
#[derive(Clone, Debug, Default)]
pub struct ClientRequest {
    pub setup: Option<SetupRequest>,
    pub ping: Option<PingRequest>,
    pub write: Option<WriteRequest>,
    pub read: Option<ReadRequest>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct SetupRequest {
    pub version: u64,
    pub mesh_share: crate::proto::MeshShare,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct PingRequest {
    pub sequence: u64,
    pub client_timestamp_ns: u64,
}

#[derive(Clone, Debug)]
pub struct WriteRequest {
    buf: Bytes,
    write_id: u64,
    queue_id: CSpan,
    packets: Vec<CSpan>,
}

impl WriteRequest {
    pub fn write_id(&self) -> u64 {
        self.write_id
    }

    pub fn queue_id(&self) -> &str {
        self.queue_id.str(&self.buf)
    }

    /// Each packet shares the frame it arrived in, which lives as long as any
    /// of them does.
    pub fn packets(&self) -> impl ExactSizeIterator<Item = Bytes> + '_ {
        self.packets.iter().map(|span| span.bytes(&self.buf))
    }
}

#[derive(Clone, Debug)]
pub struct ReadRequest {
    buf: Bytes,
    read_id: u64,
    queue_id: CSpan,
    step: u64,
    limit: u64,
    accept_encodings: Vec<i32>,
    offset: Option<(Option<CSpan>, i32)>,
}

/// Where a read starts. `id` is absent when the client left it out, which
/// reads as zero.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Offset<'a> {
    pub id: Option<&'a [u8]>,
    pub r#type: i32,
}

impl Offset<'_> {
    /// Absolute for a value the schema does not name.
    pub fn offset_type(&self) -> OffsetType {
        OffsetType::try_from(self.r#type).unwrap_or_default()
    }
}

impl ReadRequest {
    pub fn read_id(&self) -> u64 {
        self.read_id
    }

    pub fn queue_id(&self) -> &str {
        self.queue_id.str(&self.buf)
    }

    pub fn step(&self) -> u64 {
        self.step
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    pub fn accept_encodings(&self) -> &[i32] {
        &self.accept_encodings
    }

    pub fn accepts(&self, encoding: Encoding) -> bool {
        self.accept_encodings.contains(&(encoding as i32))
    }

    pub fn offset(&self) -> Option<Offset<'_>> {
        self.offset.map(|(id, r#type)| Offset {
            id: id.map(|span| span.slice(&self.buf)),
            r#type,
        })
    }
}

/// Decodes a ClientRequest with the gremlin reader.
pub(crate) fn decode_request(buf: Bytes) -> Result<ClientRequest, RequestError> {
    let mut req = CRequest::default();
    let mut packets = [CSpan::default(); PACKETS_CAP];
    let mut encodings = [0i32; ENCODINGS_CAP];
    let mut status = decode(&buf, &mut req, &mut packets, &mut encodings);
    if status != NORMFS_REQUEST_ERR_NO_SPACE {
        map_status(status)?;
        return build(buf, &req, &packets, &encodings);
    }

    let mut packets = vec![CSpan::default(); req.write_packets.max(PACKETS_CAP)];
    let mut encodings = vec![0i32; req.read_encodings.max(ENCODINGS_CAP)];
    status = decode(&buf, &mut req, &mut packets, &mut encodings);
    map_status(status)?;
    build(buf, &req, &packets, &encodings)
}

fn decode(buf: &[u8], req: &mut CRequest, packets: &mut [CSpan], encodings: &mut [i32]) -> c_int {
    // SAFETY: buf, req, packets and encodings are live and disjoint, and the C writes at most
    // packets.len() spans and encodings.len() values.
    unsafe {
        normfs_request_decode(
            buf.as_ptr(),
            buf.len(),
            req,
            packets.as_mut_ptr(),
            packets.len(),
            encodings.as_mut_ptr(),
            encodings.len(),
        )
    }
}

fn build(
    buf: Bytes,
    req: &CRequest,
    packets: &[CSpan],
    encodings: &[i32],
) -> Result<ClientRequest, RequestError> {
    let packets = packets
        .get(..req.write_packets)
        .ok_or(RequestError::NoSpace)?;
    let encodings = encodings
        .get(..req.read_encodings)
        .ok_or(RequestError::NoSpace)?;

    let setup = (req.has_setup != 0).then_some(SetupRequest {
        version: req.setup_version,
        mesh_share: crate::proto::MeshShare::try_from(req.mesh_share).unwrap_or_default(),
    });
    let ping = (req.has_ping != 0).then_some(PingRequest {
        sequence: req.ping_sequence,
        client_timestamp_ns: req.ping_client_timestamp_ns,
    });
    let write = if req.has_write != 0 {
        Some(WriteRequest {
            write_id: req.write_id,
            queue_id: req.write_queue_id.checked_utf8(&buf)?,
            packets: packets
                .iter()
                .map(|span| span.checked(&buf))
                .collect::<Result<_, _>>()?,
            buf: buf.clone(),
        })
    } else {
        None
    };
    let read = if req.has_read != 0 {
        let offset = if req.has_read_offset != 0 {
            let id = if req.has_read_offset_id != 0 {
                Some(req.read_offset_id_raw.checked(&buf)?)
            } else {
                None
            };
            Some((id, req.read_offset_type as i32))
        } else {
            None
        };
        Some(ReadRequest {
            read_id: req.read_id,
            queue_id: req.read_queue_id.checked_utf8(&buf)?,
            step: req.read_step,
            limit: req.read_limit,
            accept_encodings: encodings.to_vec(),
            offset,
            buf,
        })
    } else {
        None
    };

    Ok(ClientRequest {
        setup,
        ping,
        write,
        read,
    })
}
