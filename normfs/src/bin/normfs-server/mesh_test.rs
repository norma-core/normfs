use super::{MeshAccess, NodeId};
use crate::Args;
use clap::Parser;

#[test]
fn mesh_requires_an_explicit_listener() {
    let defaults = Args::try_parse_from(["normfs-server"]).unwrap().mesh;
    assert!(defaults.mesh_listen.is_none());
    assert!(defaults.mesh_relay.is_empty() && defaults.mesh_tcp_relay.is_empty());
    assert!(!defaults.mesh_only);
    assert!(defaults.mesh_self_relay.is_none());
    for flags in [
        "--mesh-only",
        "--mesh-invite-file invite",
        "--mesh-relay localhost:5000",
        "--mesh-tcp-relay localhost:5001",
        "--mesh-allow-peer *",
        "--mesh-listen 127.0.0.1:0 --mesh-allow-peer bad",
        "--mesh-self-relay 127.0.0.1:5000",
    ] {
        assert!(Args::try_parse_from(
            ["normfs-server"]
                .into_iter()
                .chain(flags.split_whitespace())
        )
        .is_err());
    }
}

#[test]
fn mesh_only_with_multiple_relays_and_peers() {
    let id = NodeId([1; 48]);
    let other = NodeId([0xf8; 48]);
    assert!(other.to_b64url().starts_with('-'));
    let args = Args::try_parse_from([
        "normfs-server",
        "--mesh-only",
        "--mesh-listen",
        "127.0.0.1:0",
        "--mesh-allow-peer",
        &id.to_string(),
        "--mesh-allow-peer",
        &other.to_b64url(),
        "--mesh-relay",
        "relay.example:5000",
        "--mesh-relay",
        "127.0.0.1:5001",
        "--mesh-tcp-relay",
        "relay.example:443",
    ])
    .unwrap()
    .mesh;
    assert!(args.mesh_only);
    let args = args.config().unwrap().unwrap();
    assert_eq!(args.access, MeshAccess::Only(vec![id, other]));
    assert_eq!(args.relays, ["relay.example:5000", "127.0.0.1:5001"]);
    assert_eq!(args.tcp_relays, ["relay.example:443"]);
}

#[test]
fn no_filter_and_wildcard_grant_all_but_mixed_rules_are_invalid() {
    let parse = |extra: &[&str]| {
        Args::try_parse_from(
            ["normfs-server", "--mesh-listen", "127.0.0.1:0"]
                .into_iter()
                .chain(extra.iter().copied()),
        )
        .unwrap()
        .mesh
        .config()
    };
    for extra in [&[][..], &["--mesh-allow-peer", "*"][..]] {
        assert_eq!(parse(extra).unwrap().unwrap().access, MeshAccess::All);
    }
    let id = NodeId([1; 48]).to_string();
    assert!(parse(&["--mesh-allow-peer", "*", "--mesh-allow-peer", &id]).is_err());
    assert!(parse(&["--mesh-allow-peer", &id, "--mesh-allow-peer", "*"]).is_err());
}

#[test]
fn private_link_file_survives_restart_without_overwriting_other_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("invite");
    super::write_invite(&path, "ncmesh://first").unwrap();
    super::write_invite(&path, "ncmesh://first").unwrap();
    assert!(super::write_invite(&path, "ncmesh://other").is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "ncmesh://first\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::{symlink, PermissionsExt};
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        let link = dir.path().join("symlink");
        symlink(&path, &link).unwrap();
        assert!(super::write_invite(&link, "ncmesh://first").is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(super::write_invite(&path, "ncmesh://first").is_err());
    }
}
