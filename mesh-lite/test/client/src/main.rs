//! mesh-client <state folder> <file with an invite> [local port:mesh port]...  Pairs like a real client and forwards local TCP ports.
use ncmesh::{MeshAddress, service::{MeshService, MeshServiceConfig}, stream::{MeshStreamMux, proxy_tcp_listener}};
use std::time::{Duration, Instant};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    let a: Vec<String> = std::env::args().collect();
    let addr = MeshAddress::parse(std::fs::read_to_string(&a[2])?.trim())?;
    let start = Instant::now();
    let mut config = MeshServiceConfig::new(&a[1], "0.0.0.0:0".parse()?);
    if let Ok(relay) = std::env::var("RELAY_ONLY") { config.relay_only = true; config.relays = vec![relay.parse()?]; }
    let (handle, events, worker) = MeshService::start(config).await?;
    let (mux, mut rest) = MeshStreamMux::new(handle.clone(), events);
    tokio::spawn(async move { while rest.recv().await.is_some() {} });
    let peer = handle.connect_address(addr).await?;
    mux.wait_peer_connected(peer, Duration::from_secs(20)).await?;
    println!("connected in {} ms, we are the {} side", start.elapsed().as_millis(), if handle.local_node_id().as_bytes() < peer.as_bytes() { "calling" } else { "called" });
    for p in &a[3..] {
        let (local, remote) = p.split_once(':').unwrap();
        let l = tokio::net::TcpListener::bind(("127.0.0.1", local.parse::<u16>()?)).await?;
        tokio::spawn(proxy_tcp_listener(l, mux.clone(), peer, remote.parse()?, 32));
    }
    println!("ready");
    let show = handle.clone();
    tokio::spawn(async move {
        let mut was = String::new();
        loop {
            let is = show.all_statuses().await.iter().map(|p| if !p.connected { "lost".into() } else { format!("{:?}", p.transport).split(['(', ' ']).nth(1).unwrap_or("?").to_string() }).collect::<Vec<String>>().join(",");
            if is != was { println!("{:.1} s way: {is}", start.elapsed().as_secs_f32()); was = is; }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    tokio::signal::ctrl_c().await?;
    drop(worker);
    Ok(())
}
