//! Plays NormaCore Cloud and the browser it lets in, both with the real ncmesh.
//! cloud-viewer <state folder> id                               prints the cloud's mesh id
//! cloud-viewer <state folder> <file with the station's invite> <relay ip:port> <what> [local port:mesh port]...
//! what: "stay" renews until ctrl-c. "stranger" lets another browser use the address. "silent" stops renewing. "wrong" asks with a bad request. "once" ends when the browser is in.
//! "second" asks for a second access while the first one is open.
use ncmesh::service::{MeshHandle, MeshService, MeshServiceConfig};
use ncmesh::stream::{MeshStream, MeshStreamMux, proxy_tcp_listener};
use ncmesh::{MeshAddress, NodeId};
use std::error::Error;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

async fn node(dir: &str, relay: Option<&str>) -> Result<(MeshHandle, MeshStreamMux), Box<dyn Error>> {
    let mut config = MeshServiceConfig::new(dir, "0.0.0.0:0".parse()?);
    if let Some(relay) = relay {
        config.relay_only = true;
        config.auto_upgrade_direct = false;
        config.relays = vec![relay.parse()?];
    }
    let (handle, events, worker) = MeshService::start(config).await?;
    std::mem::forget(worker);
    let (mux, mut rest) = MeshStreamMux::new(handle.clone(), events);
    tokio::spawn(async move { while rest.recv().await.is_some() {} });
    Ok((handle, mux))
}
fn request(id: NodeId) -> Vec<u8> {
    let mut b = vec![50, 0, 0, 0, 0x0a, 48];
    b.extend(id.as_bytes());
    b
}
async fn address(s: &mut MeshStream) -> Result<String, Box<dyn Error>> {
    let n = s.read_u32_le().await? as usize;
    let mut b = vec![0; n];
    s.read_exact(&mut b).await?;
    assert!(b[0] == 0x0a && b[2] < 128, "one field with a length of two bytes");
    assert_eq!((b[1] & 127) as usize | (b[2] as usize) << 7, n - 3);
    Ok(String::from_utf8(b[3..].to_vec())?)
}
async fn ends(s: &mut MeshStream, most: u64) -> String {
    let t = Instant::now();
    match timeout(Duration::from_secs(most), s.read_u8()).await {
        Err(_) => "stays open".into(),
        Ok(_) => format!("ended after {:.1} s", t.elapsed().as_secs_f32()),
    }
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    env_logger::init();
    let a: Vec<String> = std::env::args().collect();
    let (relay, what) = (a.get(3), a.get(4).map_or("", |s| s.as_str()));
    let direct = std::env::var("DIRECT").is_ok();
    let (cloud, cmux) = node(&format!("{}/cloud", a[1]), if direct { None } else { relay.map(|s| s.as_str()) }).await?;
    if a[2] == "id" {
        println!("{}", cloud.local_node_id().as_bytes().iter().map(|b| format!("{b:02x}")).collect::<String>());
        return Ok(());
    }
    let relay = relay.unwrap().as_str();
    let station = cloud.connect_address(MeshAddress::parse(std::fs::read_to_string(&a[2])?.trim())?).await?;
    cmux.wait_peer_connected(station, Duration::from_secs(40)).await?;
    println!("cloud is connected");
    let run = format!("{}/browser-{}", a[1], std::process::id());
    let (browser, bmux) = node(&run, Some(relay)).await?;
    let id = browser.local_node_id();
    let mut lease = cmux.connect(station, 3).await?;
    let start = Instant::now();
    if what == "wrong" {
        lease.write_all(&[2, 0, 0, 0, 0x0a, 0]).await?;
        println!("wrong request: {}", ends(&mut lease, 8).await);
        return Ok(());
    }
    lease.write_all(&request(id)).await?;
    let uri = match timeout(Duration::from_secs(20), address(&mut lease)).await? {
        Ok(uri) => uri,
        Err(e) => { println!("refused: {e}"); return Ok(()); }
    };
    let temporary = MeshAddress::parse(&uri)?;
    println!("address after {} ms, plain {}, not the station's own {}", start.elapsed().as_millis(), !uri.contains(['?', '@', '#']), temporary.node_id != station);
    if what == "stranger" {
        let (_other, omux) = node(&format!("{run}-other"), Some(relay)).await?;
        let to = _other.connect_address(temporary).await?;
        let met = omux.wait_peer_connected(to, Duration::from_secs(8)).await.is_ok();
        let read = match omux.connect_timeout(to, 1, Duration::from_secs(4)).await { Ok(mut s) => timeout(Duration::from_secs(3), s.read_u8()).await.map_or(true, |r| r.is_ok()), Err(_) => false };
        println!("stranger: connected {met}, may use it {read}");
        return Ok(());
    }
    println!("the browser calls first: {}", id.as_bytes() < temporary.node_id.as_bytes());
    let to = browser.connect_address(temporary).await?;
    let mut tries = 0;
    while bmux.wait_peer_connected(to, Duration::from_secs(3)).await.is_err() {                // the cloud renews from the start
        tries += 1;
        if tries == 10 { println!("the browser cannot connect in {} s", start.elapsed().as_secs()); return Ok(()); }
        lease.write_all(&request(id)).await?;
    }
    println!("browser is connected after {} ms", start.elapsed().as_millis());
    for port in [3, 9] {
        let open = bmux.connect_timeout(to, port, Duration::from_secs(4)).await.is_ok();
        println!("port {port} for the browser: {open}");
    }
    for p in &a[5..] {
        let (local, remote) = p.split_once(':').unwrap();
        let l = tokio::net::TcpListener::bind(("127.0.0.1", local.parse::<u16>()?)).await?;
        tokio::spawn(proxy_tcp_listener(l, bmux.clone(), to, remote.parse()?, 32));
    }
    println!("ready");
    if what == "once" { return Ok(()); }
    if what == "silent" {
        println!("silent cloud: {}", ends(&mut lease, 20).await);
        tokio::time::sleep(Duration::from_secs(1)).await;
        println!("the browser is still in: {}", browser.peer_status(to).await.is_some_and(|p| p.connected));
        return Ok(());
    }
    if what == "second" {
        let mut two = cmux.connect(station, 3).await?;
        two.write_all(&request(id)).await?;
        let t = Instant::now();
        while t.elapsed().as_secs() < 16 {
            lease.write_all(&request(id)).await?;
            if let Ok(r) = timeout(Duration::from_secs(2), address(&mut two)).await { println!("second access: {} after {:.0} s", if r.is_ok() { "given" } else { "refused" }, t.elapsed().as_secs_f32()); break; }
        }
        drop(two);
        lease.shutdown().await?;
        drop(lease);
        let mut three = cmux.connect(station, 3).await?;
        let t = Instant::now();
        three.write_all(&request(id)).await?;
        println!("after the first has ended: {} in {:.1} s", timeout(Duration::from_secs(9), address(&mut three)).await.is_ok_and(|r| r.is_ok()), t.elapsed().as_secs_f32());
        return Ok(());
    }
    let mut tick = tokio::time::interval(Duration::from_secs(3));
    loop {
        tokio::select! {
            _ = tick.tick() => lease.write_all(&request(id)).await?,
            r = lease.read_u8() => { println!("the station ended it after {:.1} s: {r:?}", start.elapsed().as_secs_f32()); return Ok(()); }
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    println!("still connected at the end: {}", browser.peer_status(to).await.is_some_and(|p| p.connected));
    Ok(())
}
