use super::{MeshAccess, MeshRelay, MeshServer};
use crate::NormFS;
use ncmesh::service::{MeshService, MeshServiceConfig};
use ncmesh::stream::MeshStreamMux;
use ncmesh::MeshAddress;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::task::JoinHandle;

/// Runtime options for an endpoint that shares the NormFS data directory.
#[derive(Clone, Debug)]
pub struct MeshConfig {
    pub listen: SocketAddr,
    pub access: MeshAccess,
    /// UDP relay host:port pairs. ncmesh refreshes named endpoints while running.
    pub relays: Vec<String>,
    /// TCP fallback relay host:port pairs.
    pub tcp_relays: Vec<String>,
    /// Bind an open UDP relay on a separate socket and register with it.
    pub self_relay: Option<SocketAddr>,
}

impl MeshConfig {
    /// Direct UDP with access for every authenticated peer.
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            access: MeshAccess::All,
            relays: Vec::new(),
            tcp_relays: Vec::new(),
            self_relay: None,
        }
    }

    /// Bind the sockets and register PORT_NORMFS before starting other services.
    pub async fn bind(self, fs: Arc<NormFS>) -> io::Result<MeshEndpoint> {
        let listen = self.listen;
        let mut config = MeshServiceConfig::new(fs.path.join(".mesh"), listen);
        config.root_seed_dir = Some(fs.path.clone());
        // ncmesh assigns the first handshake to the lower ID, which can be
        // the listening server even when the remote application called Dial.
        config.auto_connect = true;
        config.enable_community_relays = true;
        config.set_relays(&self.relays, &self.tcp_relays)?;

        let relay = if let Some(addr) = self.self_relay {
            if addr.is_ipv4() != listen.is_ipv4() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "mesh endpoint and self-relay must use the same address family",
                ));
            }
            let relay = MeshRelay::bind(addr).await?;
            let mut local = relay.local_addr()?;
            log::warn!("Open mesh UDP relay listening on {local}");
            if local.ip().is_unspecified() {
                local.set_ip(if !listen.ip().is_unspecified() {
                    listen.ip()
                } else if local.is_ipv4() {
                    std::net::Ipv4Addr::LOCALHOST.into()
                } else {
                    std::net::Ipv6Addr::LOCALHOST.into()
                });
            }
            config.relays.push(local);
            Some(relay)
        } else {
            None
        };

        let (handle, events, peers, worker) = MeshService::start_observed(config).await?;
        let invite = match handle.private_address(false).await {
            Ok(invite) => invite,
            Err(error) => {
                handle.shutdown().await;
                worker.await.map_err(io::Error::other)?;
                return Err(io::Error::other(error));
            }
        };
        let (mux, _) = MeshStreamMux::new(handle, events);
        let server = MeshServer::new(&mux, fs, self.access)
            .await?
            .with_peer_events(peers);
        log::info!(
            "NormFS mesh node {} listening on {}",
            mux.handle().local_node_id(),
            mux.handle().local_addr()
        );
        Ok(MeshEndpoint {
            invite,
            mux,
            server,
            relay,
            worker,
        })
    }
}

/// A dedicated endpoint. For an existing mux, use MeshServer::new instead.
pub struct MeshEndpoint {
    invite: MeshAddress,
    mux: MeshStreamMux,
    server: MeshServer,
    relay: Option<MeshRelay>,
    worker: JoinHandle<()>,
}

impl MeshEndpoint {
    /// Permanent pairing link for this identity, without network hints.
    /// Share invite().to_uri() privately. A saved peer can reconnect by ID.
    pub fn invite(&self) -> &MeshAddress {
        &self.invite
    }

    pub fn mux(&self) -> &MeshStreamMux {
        &self.mux
    }

    pub fn relay_addr(&self) -> io::Result<Option<SocketAddr>> {
        self.relay.as_ref().map(MeshRelay::local_addr).transpose()
    }

    pub async fn run(self) -> io::Result<()> {
        self.run_until(std::future::pending()).await
    }

    /// When the host stops, shut down all services sharing this endpoint.
    pub async fn run_until(self, stop: impl Future<Output = io::Result<()>>) -> io::Result<()> {
        let Self {
            invite: _,
            mux,
            server,
            relay,
            worker,
        } = self;
        let forward = async {
            match relay {
                Some(relay) => relay.run().await,
                None => std::future::pending().await,
            }
        };
        let result = tokio::select! {
            result = server.run() => result,
            result = forward => result,
            result = stop => result,
        };
        mux.shutdown().await;
        mux.handle().shutdown().await;
        worker.await.map_err(io::Error::other)?;
        result
    }
}

#[cfg(test)]
#[path = "endpoint_test.rs"]
mod endpoint_test;
