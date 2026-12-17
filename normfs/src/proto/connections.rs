//! Borrowing reader for records of `normfs/connections`.

use super::ffi::{wire_status, CBytes, CSpan};
use super::{DecodeError, EncodeError, Stamp};
use crate::connections::ConnectionInfo;
use bytes::Bytes;
use std::os::raw::c_int;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Kind {
    Unspecified = 0,
    Connected = 1,
    Disconnected = 2,
    PathChanged = 3,
    Upgraded = 4,
    Status = 5,
    Started = 6,
}
wire_enum!(Kind {
    Unspecified,
    Connected,
    Disconnected,
    PathChanged,
    Upgraded,
    Status,
    Started
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Service {
    Unspecified = 0,
    MeshSession = 1,
    NormFs = 2,
    Http = 3,
    WebSocket = 4,
}
wire_enum!(Service {
    Unspecified,
    MeshSession,
    NormFs,
    Http,
    WebSocket
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum ClientTransport {
    Unknown = 0,
    Udp = 1,
    Tcp = 2,
    WebRtc = 3,
}
wire_enum!(ClientTransport {
    Unknown,
    Udp,
    Tcp,
    WebRtc
});

impl From<ncmesh::RelayTransport> for ClientTransport {
    fn from(link: ncmesh::RelayTransport) -> Self {
        match link {
            ncmesh::RelayTransport::Unknown => Self::Unknown,
            ncmesh::RelayTransport::Udp => Self::Udp,
            ncmesh::RelayTransport::Tcp => Self::Tcp,
            ncmesh::RelayTransport::WebRtc => Self::WebRtc,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Transport {
    Unknown = 0,
    Tcp = 1,
    DirectUdp = 2,
    RelayUdp = 3,
    RelayTcp = 4,
}
wire_enum!(Transport {
    Unknown,
    Tcp,
    DirectUdp,
    RelayUdp,
    RelayTcp
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Probe {
    Unsampled = 0,
    Reply = 1,
    Timeout = 2,
}
wire_enum!(Probe {
    Unsampled,
    Reply,
    Timeout
});

/// Only report what the transport or server observed. A missing session
/// does not explain why a remote device stopped responding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum CloseReason {
    Unspecified = 0,
    PeerClosed = 1,
    ServerStopped = 2,
    EndOfStream = 3,
    IoError = 4,
    ProtocolError = 5,
    TimedOut = 6,
    WebSocketClose = 7,
}
wire_enum!(CloseReason {
    Unspecified,
    PeerClosed,
    ServerStopped,
    EndOfStream,
    IoError,
    ProtocolError,
    TimedOut,
    WebSocketClose
});

#[repr(C)]
struct CMeasurement {
    probe: c_int,
    rtt_ms: u64,
    loss_bp: u32,
    size: usize,
}

#[repr(C)]
struct CPath {
    transport: c_int,
    remote: CBytes,
    local: CBytes,
    peer_id: CBytes,
    local_id: CBytes,
    via: CBytes,
    tcp_mask: u32,
    client_transport: c_int,
    size: usize,
}

#[repr(C)]
struct CEvent {
    monotonic_stamp_ns: u64,
    local_stamp_ns: u64,
    app_start_id: u64,
    kind: c_int,
    connection_id: CBytes,
    duration_ns: u64,
    service: c_int,
    stream_id: u64,
    virtual_port: u32,
    path: *const CPath,
    measurement: *const CMeasurement,
    close_reason: c_int,
    peer_code: u32,
    active_count: u32,
    startup_offset: CBytes,
    size: usize,
}

#[derive(Default, Debug)]
#[repr(C)]
struct Decoded {
    monotonic_stamp_ns: u64,
    local_stamp_ns: u64,
    app_start_id: u64,
    kind: i64,
    connection_id: CSpan,
    duration_ns: u64,
    service: i64,
    transport: i64,
    remote: CSpan,
    local: CSpan,
    peer_id: CSpan,
    local_id: CSpan,
    stream_id: u64,
    virtual_port: u32,
    via: CSpan,
    tcp_mask: u32,
    client_transport: i64,
    probe: i64,
    rtt_ms: u64,
    loss_bp: u32,
    close_reason: i64,
    peer_code: u32,
    active_count: u32,
    startup_offset: CSpan,
}

const _: () = assert!(
    size_of::<CEvent>() == 136
        && size_of::<CPath>() == 104
        && size_of::<Decoded>() == 240
        && size_of::<CMeasurement>() == 32
);

unsafe extern "C" {
    fn normfs_connection_size(m: *const CEvent) -> usize;
    fn normfs_connection_encode(m: *const CEvent, buf: *mut u8, len: usize) -> c_int;
    fn normfs_connection_decode(buf: *const u8, len: usize, event: *mut Decoded) -> c_int;
}

pub(crate) fn encode(
    info: &ConnectionInfo,
    kind: Kind,
    stamp: normfs_time::Stamp,
    close: CloseReason,
    code: u8,
    active_count: u32,
    startup_offset: &[u8],
) -> Result<Bytes, EncodeError> {
    let path = &info.path;
    let local = path.local.map(|addr| addr.to_string()).unwrap_or_default();
    let remote = path.remote.map(|addr| addr.to_string()).unwrap_or_default();
    let mut via = [[0; ncmesh::RELAY_SHORT_ID_SIZE]; ncmesh::RELAY_MAX_HOPS as usize];
    let mut count = 0;
    let mut mask = 0;
    if let Some(trace) = path.trace {
        for (i, hop) in trace.hops().enumerate() {
            via[i] = hop.id;
            mask |= u32::from(hop.tcp) << i;
            count += 1;
        }
    }
    let id =
        |id: &Option<ncmesh::NodeId>| CBytes::of(id.as_ref().map_or(&[][..], |v| v.as_bytes()));
    let mut measurement = info.loss_bp.map(|loss_bp| CMeasurement {
        probe: if info.rtt_ms.is_some() {
            Probe::Reply
        } else {
            Probe::Timeout
        } as c_int,
        rtt_ms: info.rtt_ms.unwrap_or_default(),
        loss_bp,
        size: 0,
    });
    let mut route = CPath {
        transport: path.transport as c_int,
        remote: CBytes::of(remote.as_bytes()),
        local: CBytes::of(local.as_bytes()),
        peer_id: id(&path.peer_id),
        local_id: id(&path.local_id),
        via: CBytes::of(via[..count].as_flattened()),
        tcp_mask: mask,
        client_transport: path
            .trace
            .map(|trace| ClientTransport::from(trace.client_transport()))
            .unwrap_or_default() as c_int,
        size: 0,
    };
    let m = CEvent {
        monotonic_stamp_ns: stamp.monotonic_stamp_ns,
        local_stamp_ns: stamp.local_stamp_ns,
        app_start_id: stamp.app_start_id,
        kind: kind as c_int,
        connection_id: CBytes::of(&info.id),
        duration_ns: info.duration_ns,
        service: info.service as c_int,
        stream_id: info.stream_id.unwrap_or_default(),
        virtual_port: info.virtual_port.unwrap_or_default().into(),
        path: std::ptr::from_mut(&mut route).cast_const(),
        measurement: super::ffi::c_opt(&mut measurement),
        close_reason: close as c_int,
        peer_code: u32::from(code),
        active_count,
        startup_offset: CBytes::of(startup_offset),
        size: 0,
    };
    serialize(m)
}

pub(crate) fn started(
    stamp: normfs_time::Stamp,
    startup_offset: &[u8],
) -> Result<Bytes, EncodeError> {
    serialize(CEvent {
        monotonic_stamp_ns: stamp.monotonic_stamp_ns,
        local_stamp_ns: stamp.local_stamp_ns,
        app_start_id: stamp.app_start_id,
        kind: Kind::Started as c_int,
        connection_id: CBytes::of(&[]),
        duration_ns: 0,
        service: Service::Unspecified as c_int,
        stream_id: 0,
        virtual_port: 0,
        path: std::ptr::null(),
        measurement: std::ptr::null(),
        close_reason: CloseReason::Unspecified as c_int,
        peer_code: 0,
        active_count: 0,
        startup_offset: CBytes::of(startup_offset),
        size: 0,
    })
}

fn serialize(mut m: CEvent) -> Result<Bytes, EncodeError> {
    let ptr = std::ptr::from_mut(&mut m).cast_const();
    // SAFETY: the two numeric socket addresses, IDs and at most four hops
    // and optional sample stay live through both calls. Only size caches are written.
    let len = unsafe { normfs_connection_size(ptr) };
    let mut data = vec![0; len];
    // SAFETY: the message is unchanged since sizing and data has exactly len bytes.
    match unsafe { normfs_connection_encode(ptr, data.as_mut_ptr(), len) } {
        0 => Ok(data.into()),
        1 => Err(EncodeError::BadLength),
        other => Err(EncodeError::UnknownStatus(other)),
    }
}

/// One connection change. Bytes and socket addresses borrow the original queue entry.
#[derive(Debug)]
pub struct Event {
    buf: Bytes,
    c: Decoded,
}

impl Event {
    pub fn decode(buf: Bytes) -> Result<Self, DecodeError> {
        let mut c = Decoded::default();
        // SAFETY: buf and c are separate and live, and C writes only c.
        wire_status(unsafe { normfs_connection_decode(buf.as_ptr(), buf.len(), &mut c) })?;
        c.connection_id.checked(&buf)?;
        c.startup_offset.checked(&buf)?;
        c.peer_id.checked(&buf)?;
        c.local_id.checked(&buf)?;
        c.via.checked(&buf)?;
        c.local.checked_utf8(&buf)?;
        c.remote.checked_utf8(&buf)?;
        Ok(Self { buf, c })
    }

    pub fn kind(&self) -> Kind {
        Kind::try_from(self.c.kind as i32).unwrap_or_default()
    }
    pub fn service(&self) -> Service {
        Service::try_from(self.c.service as i32).unwrap_or_default()
    }
    /// Incoming link at the first relay. Older records only identify TCP.
    pub fn client_transport(&self) -> ClientTransport {
        use ClientTransport::{Tcp, Udp, Unknown, WebRtc};
        if !matches!(self.transport(), Transport::RelayUdp | Transport::RelayTcp)
            || self.via().is_empty()
        {
            return Unknown;
        }
        let reported = ClientTransport::try_from(self.c.client_transport as i32);
        match (reported, self.tcp_mask() & 1 != 0) {
            (Ok(Unknown | Tcp), true) => Tcp,
            (Ok(link @ (Udp | WebRtc)), false) => link,
            _ => Unknown,
        }
    }

    pub fn transport(&self) -> Transport {
        Transport::try_from(self.c.transport as i32).unwrap_or_default()
    }
    pub fn close_reason(&self) -> CloseReason {
        CloseReason::try_from(self.c.close_reason as i32).unwrap_or_default()
    }
    /// The peer defines the meaning of this byte. Zero is a valid code.
    pub fn peer_code(&self) -> Option<u8> {
        (self.close_reason() == CloseReason::PeerClosed)
            .then(|| u8::try_from(self.c.peer_code).ok())
            .flatten()
    }
    /// Number of open sessions, streams and sockets after this event.
    pub fn active_count(&self) -> u32 {
        self.c.active_count
    }
    /// Absolute read offset of this run's CK_STARTED, including the marker itself.
    pub fn startup_offset(&self) -> &[u8] {
        self.c.startup_offset.slice(&self.buf)
    }
    pub fn connection_id(&self) -> &[u8] {
        self.c.connection_id.slice(&self.buf)
    }
    pub fn stamp(&self) -> Stamp {
        Stamp {
            monotonic_stamp_ns: self.c.monotonic_stamp_ns,
            local_stamp_ns: self.c.local_stamp_ns,
            app_start_id: self.c.app_start_id,
        }
    }
    pub fn monotonic_stamp_ns(&self) -> u64 {
        self.c.monotonic_stamp_ns
    }
    pub fn local_stamp_ns(&self) -> u64 {
        self.c.local_stamp_ns
    }
    pub fn app_start_id(&self) -> u64 {
        self.c.app_start_id
    }
    pub fn duration_ns(&self) -> u64 {
        self.c.duration_ns
    }
    pub fn remote(&self) -> &str {
        self.c.remote.str(&self.buf)
    }
    pub fn local(&self) -> &str {
        self.c.local.str(&self.buf)
    }
    pub fn peer_id(&self) -> &[u8] {
        self.c.peer_id.slice(&self.buf)
    }
    pub fn local_id(&self) -> &[u8] {
        self.c.local_id.slice(&self.buf)
    }
    pub fn stream_id(&self) -> u64 {
        self.c.stream_id
    }
    pub fn virtual_port(&self) -> u32 {
        self.c.virtual_port
    }
    /// Concatenated 8-byte relay IDs from the peer toward the server.
    pub fn via(&self) -> &[u8] {
        self.c.via.slice(&self.buf)
    }
    pub fn probe(&self) -> Probe {
        Probe::try_from(self.c.probe as i32).unwrap_or_default()
    }
    pub fn rtt_ms(&self) -> Option<u64> {
        (self.probe() == Probe::Reply).then_some(self.c.rtt_ms)
    }
    pub fn loss_bp(&self) -> Option<u32> {
        (self.probe() != Probe::Unsampled).then_some(self.c.loss_bp)
    }
    pub fn tcp_mask(&self) -> u32 {
        self.c.tcp_mask
    }
}
