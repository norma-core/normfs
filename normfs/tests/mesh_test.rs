mod common;

use bytes::Bytes;
use ncmesh::service::{MeshService, MeshServiceConfig, TransportKind};
use ncmesh::stream::{MeshStream, MeshStreamMux, PORT_NORMFS};
use ncmesh::MeshAddress;
use normfs::proto::{read_response, Request, ServerResponse};
use normfs::server::mesh::{MeshAccess, MeshConfig, MeshServer};
use normfs::QueueSettings;
use std::net::SocketAddr;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

const LOCAL: &str = "127.0.0.1:0";
const TIMEOUT: Duration = Duration::from_secs(30);

async fn send(stream: &mut MeshStream, request: Request<'_>) {
    let payload = request.encode().unwrap();
    stream.write_u64_le(payload.len() as u64).await.unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn recv(stream: &mut MeshStream) -> ServerResponse {
    let len = stream.read_u64_le().await.unwrap();
    assert!(len < 1024 * 1024);
    let mut payload = vec![0; len as usize];
    stream.read_exact(&mut payload).await.unwrap();
    ServerResponse::decode(payload.into()).unwrap()
}

async fn assert_denied(dialer: &MeshStreamMux, id: ncmesh::NodeId) {
    match dialer.connect(id, PORT_NORMFS).await {
        Ok(mut stream) => assert!(stream.read_u8().await.is_err()),
        Err(e) => assert_eq!(e, ncmesh::MeshError::Rejected),
    }
}

async fn exchange(relay: Option<SocketAddr>) {
    let dir = TempDir::new().unwrap();
    let fs = common::memory_fs(&dir, QueueSettings::all_active()).await;
    let endpoint = |name| {
        let mut cfg = MeshServiceConfig::new(dir.path().join(name), LOCAL.parse().unwrap());
        if let Some(addr) = relay {
            cfg.set_relays(&[format!("localhost:{}", addr.port())], &[])
                .unwrap();
        }
        cfg.relay_only = relay.is_some();
        cfg
    };

    let (client, events, client_task) = MeshService::start(endpoint("client")).await.unwrap();
    let (dialer, _) = MeshStreamMux::new(client.clone(), events);
    let allowed = [client.local_node_id()];
    let mut cfg = endpoint(".mesh");
    if relay.is_none() {
        cfg.root_seed_dir = Some(dir.path().to_owned());
    }
    cfg.allowed_peer_ids.extend(allowed);
    let (host, events, host_task) = MeshService::start(cfg).await.unwrap();
    let (mux, _) = MeshStreamMux::new(host.clone(), events);
    let server = MeshServer::new(&mux, fs.clone(), MeshAccess::Only(allowed.to_vec()))
        .await
        .unwrap();
    let serving = tokio::spawn(server.run());

    let id = host.local_node_id();
    let address = match relay {
        Some(addr) => MeshAddress::new(id).with_relays([addr]),
        None => MeshAddress::new(id).with_direct_addrs([host.local_addr()]),
    };
    client.connect_address(address).await.unwrap();
    dialer.wait_peer_connected(id, TIMEOUT).await.unwrap();
    let path = client.peer_status(id).await.unwrap().transport.unwrap();
    match relay {
        None => assert_eq!(path, TransportKind::Direct(host.local_addr())),
        Some(addr) => {
            assert!(matches!(path, TransportKind::Relayed { relay, .. } if relay == addr))
        }
    }

    let mut stream = dialer.connect(id, PORT_NORMFS).await.unwrap();
    // The relayed case uses a shared mux with its own seed.
    assert_eq!(id == fs.get_mesh_peer_id(), relay.is_none());
    send(&mut stream, Request::Setup { version: 1 }).await;
    let response = recv(&mut stream).await;
    let setup = response.setup().unwrap();
    assert_eq!(setup.mesh_peer_id().as_ref(), stream.peer_id().as_bytes());
    assert_eq!(setup.instance_id_bytes(), fs.get_instance_id_bytes());

    let payload = Bytes::from(vec![0xa5; 160 * 1024]);
    send(
        &mut stream,
        Request::Write {
            write_id: 7,
            queue_id: "mesh",
            packets: std::slice::from_ref(&payload),
        },
    )
    .await;
    let ack = recv(&mut stream).await;
    let write = ack.write().unwrap();
    assert_eq!(write.write_id(), 7);
    assert_eq!(write.result_value(), 0);

    send(
        &mut stream,
        Request::Read {
            read_id: 8,
            queue_id: "mesh",
            offset: None,
            limit: 1,
            step: 1,
            accept_encodings: &[],
        },
    )
    .await;
    for result in [
        read_response::Result::RrStart,
        read_response::Result::RrEntry,
        read_response::Result::RrEnd,
    ] {
        let frame = recv(&mut stream).await;
        let read = frame.read().unwrap();
        assert_eq!(read.read_id(), 8);
        assert_eq!(read.result(), result);
        if result == read_response::Result::RrEntry {
            assert_eq!(read.data(), payload);
        }
    }

    // A bad frame must close just this stream. The session remains authenticated.
    stream.write_u64_le(u64::MAX).await.unwrap();
    assert!(stream.read_u8().await.is_err());
    serving.abort();
    assert!(serving.await.unwrap_err().is_cancelled());

    let restricted = MeshServer::new(&mux, fs.clone(), MeshAccess::Only(Vec::new()))
        .await
        .unwrap();
    let serving = tokio::spawn(restricted.run());
    assert_denied(&dialer, id).await;
    assert!(client.peer_status(id).await.unwrap().connected);
    serving.abort();
    dialer.shutdown().await;
    mux.shutdown().await;
    client.shutdown().await;
    host.shutdown().await;
    client_task.await.unwrap();
    host_task.await.unwrap();
    fs.close().await.unwrap();
}

#[tokio::test]
async fn direct_udp_without_relays() {
    timeout(TIMEOUT, exchange(None)).await.unwrap();
}

#[tokio::test]
async fn embedded_relay_without_direct_routes() {
    let relay = normfs::server::mesh::MeshRelay::bind(LOCAL.parse().unwrap())
        .await
        .unwrap();
    let addr = relay.local_addr().unwrap();
    let task = tokio::spawn(relay.run());
    timeout(TIMEOUT, exchange(Some(addr))).await.unwrap();
    task.abort();
}

#[tokio::test]
async fn embedded_endpoint_discovers_a_named_relay_from_its_mesh_socket() {
    let dir = TempDir::new().unwrap();
    let fs = common::memory_fs(&dir, QueueSettings::all_active()).await;
    let receiver = tokio::net::UdpSocket::bind(LOCAL).await.unwrap();
    let relay = format!("localhost:{}", receiver.local_addr().unwrap().port());
    let mut cfg = MeshConfig::new(LOCAL.parse().unwrap());
    cfg.relays = vec![relay.clone(), relay.clone()];
    let endpoint = cfg.bind(fs.clone()).await.unwrap();
    let handle = endpoint.mux().handle();
    let shared = handle.shareable_address(true).await.unwrap();
    assert_eq!(shared.hosts.udp, [relay]);
    assert!(shared.relays.is_empty());
    let mut buf = [0; ncmesh::UDP_CAP];
    let (len, from) = timeout(TIMEOUT, receiver.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(from, handle.local_addr());
    assert_eq!(len, ncmesh::RELAY_HELLO_SIZE);
    endpoint.run_until(async { Ok(()) }).await.unwrap();
    fs.close().await.unwrap();
}

#[tokio::test]
async fn embedded_endpoint_allows_a_new_peer_then_restricts_it_on_restart() {
    timeout(TIMEOUT, async {
        let dir = TempDir::new().unwrap();
        let fs = common::memory_fs(&dir, QueueSettings::all_active()).await;
        let local = LOCAL.parse().unwrap();
        let mut previous = None;
        for restricted in [false, true] {
            let cfg = MeshServiceConfig::new(dir.path().join("client"), local);
            let (client, events, worker) = MeshService::start(cfg).await.unwrap();
            let (dialer, _) = MeshStreamMux::new(client.clone(), events);
            let mut cfg = MeshConfig::new(local);
            cfg.self_relay = Some(local);
            if restricted {
                cfg.access = MeshAccess::Only(vec![ncmesh::NodeId([9; 48])]);
            }
            let host = cfg.bind(fs.clone()).await.unwrap();
            let handle = host.mux().handle();
            let id = handle.local_node_id();
            assert_eq!(id, fs.get_mesh_peer_id());
            let address = MeshAddress::new(id).with_direct_addrs([handle.local_addr()]);
            assert_ne!(host.relay_addr().unwrap().unwrap(), handle.local_addr());
            let (stop, done) = tokio::sync::oneshot::channel();
            let task =
                tokio::spawn(host.run_until(async { done.await.map_err(std::io::Error::other) }));
            client.connect_address(address).await.unwrap();
            dialer.wait_peer_connected(id, TIMEOUT).await.unwrap();
            if restricted {
                assert_eq!(previous, Some(id));
                assert_denied(&dialer, id).await;
            } else {
                let mut stream = dialer.connect(id, PORT_NORMFS).await.unwrap();
                send(
                    &mut stream,
                    Request::Ping {
                        sequence: 42,
                        client_timestamp_ns: 0,
                    },
                )
                .await;
                let pong = recv(&mut stream).await.ping().unwrap();
                assert_eq!(pong.request.unwrap().sequence, 42);
                previous = Some(id);
            }
            dialer.shutdown().await;
            client.shutdown().await;
            worker.await.unwrap();
            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
        }
        fs.close().await.unwrap();
    })
    .await
    .unwrap();
}
