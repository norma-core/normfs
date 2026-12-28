mod common;

use bytes::Bytes;
use ncmesh::service::{
    ConnectDecision, MeshService, MeshServiceConfig, PeerEvent, PeerState, TransportKind,
};
use ncmesh::stream::{MeshStream, MeshStreamMux, PORT_NORMFS};
use ncmesh::MeshAddress;
use normfs::connections::{ClientTransport, CloseReason, Service, Transport};
use normfs::proto::connections::{Event, Kind};
use normfs::proto::{read_response, MeshStatus, Request, ServerResponse};
use normfs::server::mesh::{MeshAccess, MeshConfig, MeshServer};
use normfs::{NormFS, QueueSettings, CONNECTIONS_QUEUE};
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

async fn open_connections(fs: &NormFS) -> Vec<Event> {
    let queue = fs.resolve(CONNECTIONS_QUEUE);
    let Ok(last) = fs.get_last_id(&queue) else {
        return Vec::new();
    };
    let count = last.to_u64().unwrap() + 1;
    let (tx, mut rx) = tokio::sync::mpsc::channel(count as usize);
    fs.read(
        &queue,
        normfs::ReadPosition::Absolute(normfs::UintN::zero()),
        count,
        1,
        tx,
    )
    .await
    .unwrap();
    let mut active = std::collections::BTreeMap::new();
    for _ in 0..count {
        let event = Event::decode(rx.recv().await.unwrap().data).unwrap();
        let expected = event.active_count() as usize;
        match event.kind() {
            Kind::Started => active.clear(),
            Kind::Disconnected => {
                assert!(active.remove(event.connection_id()).is_some());
            }
            Kind::Connected | Kind::PathChanged | Kind::Upgraded | Kind::Status => {
                active.insert(event.connection_id().to_vec(), event);
            }
            Kind::Unspecified => panic!("unspecified connection event"),
        }
        assert_eq!(active.len(), expected);
    }
    active.into_values().collect()
}

// Session and stream opens can interleave and a closed peer may reconnect
// immediately. Read a complete prefix over the authenticated stream and match
// events by the server's connection ID, independently of other traffic.
async fn history_through(
    fs: &NormFS,
    stream: &mut MeshStream,
    id: &[u8],
    kind: Kind,
) -> Vec<Bytes> {
    let queue = fs.resolve(CONNECTIONS_QUEUE);
    let mut previous = 0;
    loop {
        let count = fs.get_last_id(&queue).unwrap().to_u64().unwrap() + 1;
        if count == previous {
            tokio::task::yield_now().await;
            continue;
        }
        previous = count;
        send(
            stream,
            Request::Read {
                read_id: 6,
                queue_id: CONNECTIONS_QUEUE,
                offset: None,
                limit: count,
                step: 1,
                accept_encodings: &[],
            },
        )
        .await;
        assert_eq!(
            recv(stream).await.read().unwrap().result(),
            read_response::Result::RrStart
        );
        let mut records = Vec::new();
        let mut found = false;
        for _ in 0..count {
            let frame = recv(stream).await;
            let response = frame.read().unwrap();
            assert_eq!(response.result(), read_response::Result::RrEntry);
            let e = Event::decode(response.data()).unwrap();
            if e.connection_id() == id {
                found |= e.kind() == kind;
                records.push(response.data());
            }
        }
        assert_eq!(
            recv(stream).await.read().unwrap().result(),
            read_response::Result::RrEnd
        );
        if found {
            return records;
        }
    }
}

async fn assert_read_only(stream: &mut MeshStream, records: &[Bytes]) {
    send(
        stream,
        Request::Write {
            write_id: 9,
            queue_id: CONNECTIONS_QUEUE,
            packets: records,
        },
    )
    .await;
    assert_ne!(recv(stream).await.write().unwrap().result_value(), 0);
}

async fn assert_denied(dialer: &MeshStreamMux, id: ncmesh::NodeId) {
    match dialer.connect(id, PORT_NORMFS).await {
        Ok(mut stream) => assert!(stream.read_u8().await.is_err()),
        Err(e) => assert_eq!(e, ncmesh::MeshError::Rejected),
    }
}

async fn exchange(relay: Option<SocketAddr>, defer_admission: bool) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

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

    let (client, events, mut client_peers, client_task) =
        MeshService::start_observed(endpoint("client"))
            .await
            .unwrap();
    let (dialer, _) = MeshStreamMux::new(client.clone(), events);
    let allowed = [client.local_node_id()];
    let mut cfg = endpoint(".mesh");
    let approved = Arc::new(AtomicBool::new(false));
    if defer_admission {
        let approved = approved.clone();
        cfg.connect_hook = Some(Arc::new(move |_| {
            if approved.load(Ordering::Acquire) {
                ConnectDecision::Allow
            } else {
                // Outlast the test so that only a wakeup can complete enrollment.
                ConnectDecision::waiting_auth_after(TIMEOUT * 2)
            }
        }));
    }
    if relay.is_none() {
        cfg.root_seed_dir = Some(dir.path().to_owned());
    }
    let (host, events, peers, host_task) = MeshService::start_observed(cfg).await.unwrap();
    let (mux, _) = MeshStreamMux::new(host.clone(), events);
    let server = MeshServer::new(&mux, fs.clone(), MeshAccess::Only(allowed.to_vec()))
        .await
        .unwrap()
        .with_peer_events(peers);
    let serving = tokio::spawn(server.run());

    let id = host.local_node_id();
    let public = MeshAddress::new(id);
    assert!(client.connect_address(public).await.is_err());
    let invite = host.private_address(false).await.unwrap();
    let address = match relay {
        Some(addr) => invite.with_relays([addr]),
        None => invite.with_direct_addrs([host.local_addr()]),
    };
    client.connect_address(address).await.unwrap();
    if defer_admission {
        assert!(matches!(
            client_peers.recv().await,
            Some(PeerEvent::WaitingAuth { peer_id, .. }) if peer_id == id
        ));
        let pending = host.peer_status(client.local_node_id()).await.unwrap();
        assert_eq!(pending.state, PeerState::WaitingAuth);
        assert!(open_connections(&fs).await.is_empty());
        approved.store(true, Ordering::Release);
        host.notify_auth_updated(client.local_node_id())
            .await
            .unwrap();
    }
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
    send(
        &mut stream,
        Request::Setup {
            version: 1,
            mesh_share: normfs::proto::MeshShare::Invite,
        },
    )
    .await;
    let response = recv(&mut stream).await;
    let setup = response.setup().unwrap();
    assert_eq!(setup.mesh_peer_id().as_ref(), stream.peer_id().as_bytes());
    assert_eq!(setup.instance_id_bytes(), fs.get_instance_id_bytes());

    assert!(setup.mesh_invite().is_empty());
    assert_eq!(setup.mesh_status(), MeshStatus::Enabled);
    assert_eq!(fs.mesh_status(id), MeshStatus::Enabled);
    if id != fs.get_mesh_peer_id() {
        assert_eq!(fs.mesh_status(fs.get_mesh_peer_id()), MeshStatus::Disabled);
    }
    let session = open_connections(&fs)
        .await
        .into_iter()
        .find(|r| r.service() == Service::NormFs)
        .unwrap();
    assert_eq!(session.local_id(), id.as_bytes());
    assert_eq!(session.peer_id(), client.local_node_id().as_bytes());
    assert_eq!(session.stream_id(), stream.stream_id());
    assert_eq!(session.virtual_port(), u32::from(PORT_NORMFS));
    if let Some(addr) = relay {
        assert_eq!(session.transport(), Transport::RelayUdp);
        assert_eq!(session.client_transport(), ClientTransport::Udp);
        assert_eq!(session.remote(), addr.to_string());
        assert_eq!(session.via().len(), 8);
    } else {
        assert_eq!(session.transport(), Transport::DirectUdp);
        assert_eq!(session.client_transport(), ClientTransport::Unknown);
        assert!(session.via().is_empty());
        assert_eq!(session.remote(), client.local_addr().to_string());
    }
    let records = history_through(&fs, &mut stream, session.connection_id(), Kind::Connected).await;
    let event = Event::decode(records[0].clone()).unwrap();
    assert_eq!(event.kind(), Kind::Connected);
    assert_eq!(event.peer_id(), client.local_node_id().as_bytes());
    assert_eq!(event.local_id(), id.as_bytes());
    assert_eq!(event.client_transport(), session.client_transport());
    assert_eq!(event.via().len(), if relay.is_some() { 8 } else { 0 });
    assert_read_only(&mut stream, &records).await;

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
    while open_connections(&fs)
        .await
        .iter()
        .any(|c| c.connection_id() == session.connection_id())
    {
        tokio::task::yield_now().await;
    }
    serving.abort();
    assert!(serving.await.unwrap_err().is_cancelled());
    assert_eq!(fs.mesh_status(id), MeshStatus::Disabled);
    while !open_connections(&fs).await.is_empty() {
        tokio::task::yield_now().await;
    }

    let restricted = MeshServer::new(&mux, fs.clone(), MeshAccess::Only(Vec::new()))
        .await
        .unwrap();
    let serving = tokio::spawn(restricted.run());
    assert_denied(&dialer, id).await;
    assert!(client.peer_status(id).await.unwrap().connected);
    assert!(open_connections(&fs).await.is_empty());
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
async fn idle_mesh_peers_keep_the_last_path_and_their_own_close_code() {
    timeout(TIMEOUT, async {
        let dir = TempDir::new().unwrap();
        let fs = common::memory_fs(&dir, QueueSettings::all_active()).await;
        let local = LOCAL.parse().unwrap();
        let host = MeshConfig::new(local).bind(fs.clone()).await.unwrap();
        let id = host.mux().handle().local_node_id();
        let addr = host.mux().handle().local_addr();
        let invite = host.invite().clone();
        let (stop, done) = tokio::sync::oneshot::channel();
        let task =
            tokio::spawn(host.run_until(async { done.await.map_err(std::io::Error::other) }));
        // The authorized reader shares the server with the two peers.
        // Closing either peer must leave the reader and its stream intact.
        let cfg = MeshServiceConfig::new(dir.path().join("reader"), local);
        let (reader, events, reader_task) = MeshService::start(cfg).await.unwrap();
        let (reader_mux, _) = MeshStreamMux::new(reader.clone(), events);
        reader
            .connect_address(invite.clone().with_direct_addrs([addr]))
            .await
            .unwrap();
        let mut stream = reader_mux.connect(id, PORT_NORMFS).await.unwrap();
        while open_connections(&fs).await.len() != 2 {
            tokio::task::yield_now().await;
        }
        let reader_sessions = open_connections(&fs).await;
        for code in [0u8, 17] {
            let cfg = MeshServiceConfig::new(dir.path().join(format!("peer-{code}")), local);
            let (client, events, worker) = MeshService::start(cfg).await.unwrap();
            let (dialer, _) = MeshStreamMux::new(client.clone(), events);
            client
                .connect_address(invite.clone().with_direct_addrs([addr]))
                .await
                .unwrap();
            dialer.wait_peer_connected(id, TIMEOUT).await.unwrap();
            let open = loop {
                if let Some(row) = open_connections(&fs)
                    .await
                    .into_iter()
                    .find(|c| c.peer_id() == client.local_node_id().as_bytes())
                {
                    break row;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(open.service(), Service::MeshSession);
            client.close_peer(id, code).await.unwrap();
            let records =
                history_through(&fs, &mut stream, open.connection_id(), Kind::Disconnected).await;
            let live = open_connections(&fs).await;
            assert_eq!(live.len(), reader_sessions.len());
            for record in &reader_sessions {
                assert!(live
                    .iter()
                    .any(|c| c.connection_id() == record.connection_id()
                        && c.peer_id() == reader.local_node_id().as_bytes()));
            }
            let first = Event::decode(records[0].clone()).unwrap();
            let last = Event::decode(records.last().unwrap().clone()).unwrap();
            assert_eq!(last.active_count(), 2);
            assert_eq!(first.kind(), Kind::Connected);
            assert_eq!(first.peer_code(), None);
            assert_eq!(first.connection_id(), open.connection_id());
            assert_eq!(last.kind(), Kind::Disconnected);
            assert_eq!(last.connection_id(), open.connection_id());
            assert_eq!(last.close_reason(), CloseReason::PeerClosed);
            assert_eq!(last.peer_code(), Some(code));
            assert_eq!(last.peer_id(), client.local_node_id().as_bytes());
            assert_eq!(last.transport(), Transport::DirectUdp);
            assert_eq!(last.remote(), client.local_addr().to_string());
            // The observer can read another peer's valid open and close
            // records, but cannot append either on that peer's behalf.
            assert_read_only(&mut stream, &records).await;
            dialer.shutdown().await;
            client.shutdown().await;
            worker.await.unwrap();
        }
        drop(stream);
        reader_mux.shutdown().await;
        reader.shutdown().await;
        reader_task.await.unwrap();
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        fs.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn silent_peer_releases_its_session_and_idle_normfs_stream() {
    timeout(TIMEOUT, async {
        let dir = TempDir::new().unwrap();
        let fs = common::memory_fs(&dir, QueueSettings::all_active()).await;
        let local = LOCAL.parse().unwrap();
        let host = MeshConfig::new(local).bind(fs.clone()).await.unwrap();
        let id = host.mux().handle().local_node_id();
        let addr = host.mux().handle().local_addr();
        let invite = host.invite().clone().with_direct_addrs([addr]);
        let (stop, done) = tokio::sync::oneshot::channel();
        let serving =
            tokio::spawn(host.run_until(async { done.await.map_err(std::io::Error::other) }));

        let cfg = MeshServiceConfig::new(dir.path().join("client"), local);
        let mut previous = None;
        for sequence in [1, 2] {
            let (client, events, worker) = MeshService::start(cfg.clone()).await.unwrap();
            let (dialer, _) = MeshStreamMux::new(client.clone(), events);
            let peer = client.local_node_id();
            let address = if let Some(first) = previous {
                assert_eq!(first, peer);
                MeshAddress::new(id).with_direct_addrs([addr])
            } else {
                invite.clone()
            };
            client.connect_address(address).await.unwrap();
            let mut stream = dialer.connect(id, PORT_NORMFS).await.unwrap();
            send(
                &mut stream,
                Request::Ping {
                    sequence,
                    client_timestamp_ns: 0,
                },
            )
            .await;
            let pong = recv(&mut stream).await.ping().unwrap();
            assert_eq!(pong.request.unwrap().sequence, sequence);
            let live = loop {
                let rows = open_connections(&fs).await;
                if rows.len() >= 2 {
                    break rows;
                }
                tokio::task::yield_now().await;
            };
            assert_eq!(live.len(), 2);
            assert!(live.iter().all(|c| c.peer_id() == peer.as_bytes()));
            assert!(live.iter().any(|c| c.service() == Service::MeshSession));
            assert!(live.iter().any(|c| c.service() == Service::NormFs));

            if previous.is_none() {
                // Keep the stream open while losing the transport. Neither a
                // stream FIN nor a session CLOSE can wake the server reader.
                worker.abort();
                assert!(worker.await.unwrap_err().is_cancelled());
                while !open_connections(&fs).await.is_empty() {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                previous = Some(peer);
            } else {
                client.shutdown().await;
                worker.await.unwrap();
            }
            dialer.shutdown().await;
        }
        stop.send(()).unwrap();
        serving.await.unwrap().unwrap();
        fs.close().await.unwrap();
    })
    .await
    .expect("stale connection or same-identity reconnect stalled");
}

#[tokio::test]
async fn direct_udp_without_relays() {
    timeout(TIMEOUT, exchange(None, false)).await.unwrap();
}

#[tokio::test]
async fn deferred_admission_counts_only_the_authorized_session_and_resumes_queue_access() {
    timeout(TIMEOUT, exchange(None, true)).await.unwrap();
}

#[tokio::test]
async fn embedded_relay_without_direct_routes() {
    let relay = normfs::server::mesh::MeshRelay::bind(LOCAL.parse().unwrap())
        .await
        .unwrap();
    let addr = relay.local_addr().unwrap();
    let task = tokio::spawn(relay.run());
    timeout(TIMEOUT, exchange(Some(addr), false)).await.unwrap();
    task.abort();
}

#[tokio::test]
async fn embedded_endpoint_discovers_a_named_relay_from_its_mesh_socket() {
    let dir = TempDir::new().unwrap();
    let fs = common::memory_fs(&dir, QueueSettings::all_active()).await;
    let receiver = ncmesh::cover::Socket::bind(LOCAL).await.unwrap();
    let relay = format!("localhost:{}", receiver.local_addr().unwrap().port());
    let mut cfg = MeshConfig::new(LOCAL.parse().unwrap());
    cfg.relays = vec![relay.clone(), relay.clone()];
    let endpoint = cfg.bind(fs.clone()).await.unwrap();
    let handle = endpoint.mux().handle();
    let shared = handle.shareable_address(true).await.unwrap();
    assert_eq!(shared.hosts.udp, [relay]);
    assert!(shared.relays.is_empty());
    let mut buf = [0; ncmesh::UDP_CAP];
    let mut reply = [0; ncmesh::UDP_CAP];
    let clock = ncmesh::MonotonicClock::new();
    let mut state = ncmesh::RelayState::new(4, 4, 64, 1, clock.now_ms()).unwrap();
    let local = receiver.local_addr().unwrap();
    // Complete a real relay binding before checking the catalog request.
    timeout(TIMEOUT, async {
        loop {
            let (len, from) = receiver.recv_from(&mut buf).await.unwrap();
            assert_eq!(from, handle.local_addr());
            let path = ncmesh::EncodedPath::from_sockets(&[1; 16], 1, local, from, &[]).unwrap();
            let now = clock.now_ms();
            if let Some(request) = ncmesh::protobuf::RelaysRequest::read(&buf[..len]) {
                let slot = state.find_slot_by_path(&path, now).unwrap();
                assert_eq!(request.circuit, slot.circuit_id.as_bytes());
                assert_eq!(
                    request.transports,
                    ncmesh::service::RELAYS_TRANSPORT_UDP | ncmesh::service::RELAYS_TRANSPORT_TCP
                );
                break;
            }
            let (size, _) = state.receive(&buf[..len], &path, &mut reply, now).unwrap();
            receiver.send_to(&reply[..size], from).await.unwrap();
        }
    })
    .await
    .unwrap();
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
        let mut link = None;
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
            let address = if restricted {
                assert!(link.as_deref() == Some(host.invite().to_uri().as_str()));
                MeshAddress::new(id)
            } else {
                let uri = host.invite().to_uri();
                assert!(!uri.contains(['?', '#', '@']));
                let address = MeshAddress::parse(&uri).unwrap();
                assert_eq!(address.node_id, id);
                assert!(address.invite.is_some());
                link = Some(uri);
                address
            }
            .with_direct_addrs([handle.local_addr()]);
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
                while open_connections(&fs).await.len() != 2 {
                    tokio::task::yield_now().await;
                }
                let rows = open_connections(&fs).await;
                assert!(rows.iter().any(|c| c.service() == Service::NormFs));
                assert!(rows.iter().any(|c| c.service() == Service::MeshSession
                    && c.peer_id() == client.local_node_id().as_bytes()));
                previous = Some(id);
            }
            dialer.shutdown().await;
            client.shutdown().await;
            worker.await.unwrap();
            stop.send(()).unwrap();
            task.await.unwrap().unwrap();
            assert_eq!(fs.mesh_status(id), MeshStatus::Disabled);
            while !open_connections(&fs).await.is_empty() {
                tokio::task::yield_now().await;
            }
        }
        fs.close().await.unwrap();
    })
    .await
    .unwrap();
}
