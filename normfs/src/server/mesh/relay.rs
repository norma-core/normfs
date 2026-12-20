use ncmesh::cover::{self, Cover, Incoming};
use ncmesh::{random_bytes, EncodedPath, MonotonicClock, RelayRateLimits, RelayState, UDP_CAP};
use std::io;
use std::net::SocketAddr;
use tokio::net::UdpSocket;

const RELAY_SLOTS: u32 = 1024;

/// A single-hop UDP relay. Anyone who can reach this socket can request
/// forwarding. Queue access is checked separately by MeshServer.
pub struct MeshRelay {
    socket: UdpSocket,
    id: [u8; 16],
    state: RelayState,
    clock: MonotonicClock,
}

impl MeshRelay {
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind(addr).await?;
        let mut id = [0; 16];
        random_bytes(&mut id).map_err(io::Error::other)?;
        let clock = MonotonicClock::new();
        let mut state =
            RelayState::new(RELAY_SLOTS, 8, 1024, 1, clock.now_ms()).map_err(io::Error::other)?;
        state.set_trace_hop(ncmesh::RelayHop::ephemeral_udp().map_err(io::Error::other)?);
        let limits = RelayRateLimits::from_mbps_and_pps(20, 5000, 100, 25000);
        state
            .set_limits(limits, clock.now_ms())
            .map_err(io::Error::other)?;
        Ok(Self {
            socket,
            id,
            state,
            clock,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub async fn run(mut self) -> io::Result<()> {
        let local = self.local_addr()?;
        let mut cover = Cover::new(RELAY_SLOTS as usize);
        // Never feed an oversized datagram's truncated prefix to the decoder.
        let mut input = [0; cover::UDP_DATAGRAM_CAP + 1];
        let mut wire = [0; cover::OUT_CAP];
        let mut output = [0; UDP_CAP];
        loop {
            let (n, remote) = self.socket.recv_from(&mut input).await?;
            if n > cover::UDP_DATAGRAM_CAP {
                continue;
            }
            let now = self.clock.now_ms();
            let packet = match cover.incoming(remote, &input[..n], now) {
                Incoming::Packet(packet) => packet,
                Incoming::Reply(reply) => {
                    send(&self.socket, &reply, remote).await;
                    continue;
                }
                Incoming::Ignore => continue,
            };
            let Ok(path) = EncodedPath::from_sockets(&self.id, 1, local, remote, &[]) else {
                continue;
            };
            let Ok((len, dst)) = self.state.receive(&packet, &path, &mut output, now) else {
                continue;
            };
            let target = dst.decode().map_err(io::Error::other)?.remote;
            let outgoing = cover.outgoing(target, &output[..len], now, &mut wire);
            for datagram in outgoing.datagrams(&wire) {
                send(&self.socket, datagram, target).await;
            }
        }
    }
}

async fn send(socket: &UdpSocket, datagram: &[u8], target: SocketAddr) {
    if let Err(e) = socket.send_to(datagram, target).await {
        log::debug!("Mesh relay datagram send failed: {e}");
    }
}
