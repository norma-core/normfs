use super::resolve;

#[tokio::test]
async fn udp_relays_match_the_bound_address_family() {
    let local = Some("127.0.0.1:0".parse().unwrap());
    let hosts = ["localhost:4700".into(), "127.0.0.1:4700".into()];
    assert_eq!(
        resolve(&hosts, local).await.unwrap(),
        ["127.0.0.1:4700".parse().unwrap()]
    );
    for host in ["127.0.0.1:0", "[::1]:4700", "missing-port"] {
        assert!(resolve(&[host.into()], local).await.is_err());
    }
}
