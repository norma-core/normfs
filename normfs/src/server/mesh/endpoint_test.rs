use super::MeshServiceConfig;

#[test]
fn udp_relay_literals_must_match_the_listener_and_names_survive_configuration() {
    let mut cfg = MeshServiceConfig::new("unused", "127.0.0.1:0".parse().unwrap());
    let hosts = ["localhost:4700".into(), "127.0.0.1:4700".into()];
    cfg.set_relays(&hosts, &["localhost:443".into()]).unwrap();
    assert_eq!(cfg.relays, ["127.0.0.1:4700".parse().unwrap()]);
    assert_eq!(cfg.relay_hosts.udp, ["localhost:4700"]);
    assert_eq!(cfg.relay_hosts.tcp, ["localhost:443"]);
    for host in ["127.0.0.1:0", "[::1]:4700", "missing-port"] {
        assert!(cfg.set_relays(&[host.into()], &[]).is_err());
    }
}
