use normfs::server::mesh::{MeshAccess, MeshConfig, NodeId};
use std::net::SocketAddr;

#[derive(Debug, clap::Args)]
pub(super) struct MeshArgs {
    /// Enable NormFS over ncmesh on this UDP socket
    #[arg(long, value_name = "IP:PORT")]
    mesh_listen: Option<SocketAddr>,

    /// Allow only these peers (repeatable hex or base64url IDs). Omit or use '*' for all authenticated peers
    #[arg(long, value_name = "NODE_ID|*", requires = "mesh_listen", allow_hyphen_values = true, value_parser = parse_peer)]
    mesh_allow_peer: Vec<Peer>,

    /// Disable the regular TCP listener
    #[arg(long, requires = "mesh_listen", conflicts_with = "addr")]
    pub(super) mesh_only: bool,

    /// Add a UDP relay for peer discovery and fallback (repeatable)
    #[arg(long, value_name = "HOST:PORT", requires = "mesh_listen")]
    mesh_relay: Vec<String>,

    /// Add a TCP relay for networks that block UDP (repeatable)
    #[arg(long, value_name = "HOST:PORT", requires = "mesh_listen")]
    mesh_tcp_relay: Vec<String>,

    /// Run an open single-hop UDP relay on a separate socket
    #[arg(long, value_name = "IP:PORT", requires = "mesh_listen")]
    mesh_self_relay: Option<SocketAddr>,
}

#[derive(Debug, Clone)]
enum Peer {
    All,
    Id(NodeId),
}

fn parse_peer(text: &str) -> Result<Peer, &'static str> {
    if text == "*" {
        return Ok(Peer::All);
    }
    NodeId::from_b64url_or_hex(text)
        .ok()
        .filter(|id| *id != NodeId::ZERO)
        .map(Peer::Id)
        .ok_or("expected '*' or a nonzero ncmesh node ID in hex or base64url")
}

impl MeshArgs {
    pub(super) fn config(self) -> Result<Option<MeshConfig>, &'static str> {
        let Some(listen) = self.mesh_listen else {
            return Ok(None);
        };
        let mut cfg = MeshConfig::new(listen);
        let mut ids = Vec::new();
        let mut all = false;
        for peer in self.mesh_allow_peer {
            match peer {
                Peer::All => all = true,
                Peer::Id(id) => ids.push(id),
            }
        }
        if !ids.is_empty() {
            if all {
                return Err("cannot mix --mesh-allow-peer '*' with explicit peer IDs");
            }
            cfg.access = MeshAccess::Only(ids);
        }
        cfg.relays = self.mesh_relay;
        cfg.tcp_relays = self.mesh_tcp_relay;
        cfg.self_relay = self.mesh_self_relay;
        Ok(Some(cfg))
    }
}

#[cfg(test)]
#[path = "mesh_test.rs"]
mod mesh_test;
