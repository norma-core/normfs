use ncmesh::{random_bytes, EncodedPath, MonotonicClock, RelayRateLimits, RelayState, UDP_CAP};
use std::io;
use std::net::SocketAddr;
use tokio::net::UdpSocket;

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
            RelayState::new(1024, 8, 1024, 1, clock.now_ms()).map_err(io::Error::other)?;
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
        // Never feed an oversized datagram's truncated prefix to the decoder.
        let mut input = [0; UDP_CAP + 1];
        let mut output = [0; UDP_CAP];
        loop {
            let (n, remote) = self.socket.recv_from(&mut input).await?;
            if n > UDP_CAP {
                continue;
            }
            let Ok(path) = EncodedPath::from_sockets(&self.id, 1, local, remote, &[]) else {
                continue;
            };
            let Ok((len, dst)) =
                self.state
                    .receive(&input[..n], &path, &mut output, self.clock.now_ms())
            else {
                continue;
            };
            let target = dst.decode().map_err(io::Error::other)?.remote;
            if let Err(e) = self.socket.send_to(&output[..len], target).await {
                log::debug!("Mesh relay datagram send failed: {e}");
            }
        }
    }
}
