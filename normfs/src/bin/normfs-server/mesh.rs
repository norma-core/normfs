use normfs::server::mesh::{MeshAccess, MeshConfig, NodeId};
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

#[derive(Debug, clap::Args)]
pub(super) struct MeshArgs {
    /// Enable NormFS over ncmesh on this UDP socket
    #[arg(long, value_name = "IP:PORT")]
    mesh_listen: Option<SocketAddr>,

    /// Allow only these peers (repeatable hex or base64url IDs). Omit or use '*' for all authenticated peers
    #[arg(long, value_name = "NODE_ID|*", requires = "mesh_listen", allow_hyphen_values = true, value_parser = parse_peer)]
    mesh_allow_peer: Vec<Peer>,

    /// Write the permanent private pairing link to a file in a private directory
    #[arg(long, value_name = "PATH", requires = "mesh_listen")]
    pub(super) mesh_invite_file: Option<PathBuf>,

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

// A restart can reuse the same private file. Never replace a different
// identity's invite or print the link on either output stream.
pub(super) fn write_invite(path: &Path, uri: &str) -> io::Result<()> {
    let mut create = OpenOptions::new();
    create.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        create.mode(0o600);
    }
    let line = format!("{uri}\n");
    match create.open(path) {
        Ok(mut file) => {
            file.write_all(line.as_bytes())?;
            file.sync_all()
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            if !path.symlink_metadata()?.is_file() {
                return Err(e);
            }
            let mut open = OpenOptions::new();
            open.read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                open.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
            }
            let file = open.open(path)?;
            let info = file.metadata()?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if info.permissions().mode() & 0o077 != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "Mesh invite file must be private",
                    ));
                }
            }
            if !info.is_file() || info.len() != line.len() as u64 {
                return Err(e);
            }
            let mut existing = Vec::new();
            file.take(info.len() + 1).read_to_end(&mut existing)?;
            if existing != line.as_bytes() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "Mesh invite file contains a different link",
                ));
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
#[path = "mesh_test.rs"]
mod mesh_test;
