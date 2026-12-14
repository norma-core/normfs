use super::{MeshAccess, MeshRelay, MeshServer};
use crate::NormFS;
use ncmesh::service::{MeshService, MeshServiceConfig};
use ncmesh::stream::MeshStreamMux;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::lookup_host;
use tokio::task::JoinHandle;

/// Runtime options for an endpoint that shares the NormFS data directory.
#[derive(Clone, Debug)]
pub struct MeshConfig {
    pub listen: SocketAddr,
    pub access: MeshAccess,
    /// UDP relay host:port pairs, resolved at startup.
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
        match &self.access {
            MeshAccess::All => config.open_peers = true,
            MeshAccess::Only(ids) => config.allowed_peer_ids.clone_from(ids),
        }
        config.relays = resolve(&self.relays, Some(listen)).await?;
        config.tcp_relays = resolve(&self.tcp_relays, None).await?;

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

        let (handle, events, worker) = MeshService::start(config).await?;
        let (mux, _) = MeshStreamMux::new(handle, events);
        let server = MeshServer::new(&mux, fs, self.access).await?;
        log::info!(
            "NormFS mesh node {} listening on {}",
            mux.handle().local_node_id(),
            mux.handle().local_addr()
        );
        Ok(MeshEndpoint {
            mux,
            server,
            relay,
            worker,
        })
    }
}

/// A dedicated endpoint. For an existing mux, use MeshServer::new instead.
pub struct MeshEndpoint {
    mux: MeshStreamMux,
    server: MeshServer,
    relay: Option<MeshRelay>,
    worker: JoinHandle<()>,
}

impl MeshEndpoint {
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

async fn resolve(hosts: &[String], family: Option<SocketAddr>) -> io::Result<Vec<SocketAddr>> {
    let mut addrs = Vec::new();
    for host in hosts {
        let mut matched = false;
        for addr in lookup_host(host).await? {
            if addr.port() == 0
                || addr.ip().is_unspecified()
                || family.is_some_and(|local| local.is_ipv4() != addr.is_ipv4())
            {
                continue;
            }
            matched = true;
            if !addrs.contains(&addr) {
                addrs.push(addr);
            }
        }
        if !matched {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("no usable mesh relay address for {host}"),
            ));
        }
    }
    Ok(addrs)
}

#[cfg(test)]
#[path = "endpoint_test.rs"]
mod endpoint_test;
