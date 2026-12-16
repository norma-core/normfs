use crate::connections::{CloseReason, ConnectionPath, Service, Transport};
use crate::proto::connections::{Event, Kind};
use crate::{
    Error, NormFS, NormFsSettings, Persist, QueueSettings, ReadPosition, UintN, CONNECTIONS_QUEUE,
};
use bytes::Bytes;
use ncmesh::NodeId;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

async fn events(fs: &NormFS, count: usize) -> Vec<Event> {
    let queue = fs.resolve(CONNECTIONS_QUEUE);
    fs.ensure_queue_exists_for_read(&queue).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !fs
            .get_last_id(&queue)
            .is_ok_and(|id| id >= UintN::from(count as u64 - 1))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("connection writer did not catch up");
    let (tx, mut rx) = mpsc::channel(count + 1);
    timeout(
        Duration::from_secs(5),
        fs.read(
            &queue,
            ReadPosition::Absolute(UintN::zero()),
            count as u64,
            1,
            tx,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let mut result = Vec::new();
    while let Some(entry) = rx.recv().await {
        result.push(Event::decode(entry.data).unwrap());
    }
    assert_eq!(result.len(), count);
    result
}

#[tokio::test]
async fn tcp_records_survive_restart_and_clients_cannot_forge_or_close_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let new_fs = || NormFS::new(dir.path().to_owned(), NormFsSettings::default());
    let fs = Arc::new(new_fs().await.unwrap());
    assert!(fs.connections().is_empty());
    let server = crate::server::Server::new("0.0.0.0:0".parse().unwrap(), fs.clone())
        .await
        .unwrap();
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], server.local_addr().unwrap().port()));
    let task = tokio::spawn(async move { server.run().await });
    let a = tokio::net::TcpStream::connect(addr).await.unwrap();
    let b = tokio::net::TcpStream::connect(addr).await.unwrap();
    let src = [a.local_addr().unwrap(), b.local_addr().unwrap()];
    timeout(Duration::from_secs(3), async {
        while fs.connections().len() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let live = fs.connections();
    assert_ne!(live[0].id, live[1].id);
    for row in &live {
        assert!(src.contains(&row.path.remote.unwrap()));
        assert_eq!(row.path.local, Some(addr));
        assert_eq!(row.path.peer_id, None);
    }
    let queue = fs.resolve(CONNECTIONS_QUEUE);
    assert!(matches!(
        fs.enqueue(&queue, Bytes::from_static(b"bad")).await,
        Err(Error::ReservedQueue)
    ));
    assert!(matches!(
        fs.try_enqueue(&queue, Bytes::new()),
        Err(Error::ReservedQueue)
    ));
    assert!(matches!(
        fs.enqueue_batch(&queue, vec![Bytes::new()]).await,
        Err(Error::ReservedQueue)
    ));
    assert!(matches!(
        fs.close_queue(&queue).await,
        Err(Error::ReservedQueue)
    ));
    task.abort();
    let _ = task.await;
    drop(a);
    drop(b);
    timeout(Duration::from_secs(5), async {
        while !fs.connections().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    fs.close().await.unwrap();
    drop(fs);
    let fs = new_fs().await.unwrap();
    assert!(fs.connections().is_empty());
    let records = events(&fs, 4).await;
    for row in live {
        let changes = records
            .iter()
            .filter(|e| e.connection_id() == row.id)
            .collect::<Vec<_>>();
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].kind(), Kind::Connected);
        assert_eq!(changes[1].kind(), Kind::Disconnected);
        assert_eq!(changes[1].close_reason(), CloseReason::EndOfStream);
        assert_eq!(changes[0].duration_ns(), 0);
        assert_eq!(changes[0].local_stamp_ns(), row.opened_ns);
        for event in changes {
            assert_eq!(event.service(), Service::NormFs);
            assert_eq!(event.transport(), Transport::Tcp);
            assert_eq!(event.remote(), row.path.remote.unwrap().to_string());
            assert_eq!(event.local(), addr.to_string());
            assert!(event.peer_id().is_empty() && event.local_id().is_empty());
        }
    }
    fs.close().await.unwrap();
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn mesh_web_upgrade_migration_and_shutdown_share_an_id_and_the_last_path() {
    let dir = tempfile::tempdir().unwrap();
    let fs = NormFS::new(
        dir.path().to_owned(),
        NormFsSettings {
            system_queue: false,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let peer = NodeId([3; 48]);
    let path = ConnectionPath {
        transport: Transport::DirectUdp,
        remote: Some("[::1]:9090".parse().unwrap()),
        local: Some("[::1]:8090".parse().unwrap()),
        peer_id: Some(peer),
        local_id: Some(fs.get_mesh_peer_id()),
        trace: None,
    };
    let mut guard = fs
        .connected(Service::Http, path.clone(), Some((u64::MAX, 2)), None)
        .await
        .unwrap();
    guard.upgrade().await.unwrap();
    let trace = ncmesh::RelayTrace::from_forward(
        &ncmesh::protobuf::Forward {
            ttl: 1,
            via: &[
                1, 2, 3, 4, 5, 6, 7, 8, 2, 2, 3, 4, 5, 6, 7, 8, 3, 2, 3, 4, 5, 6, 7, 8,
            ],
            tcp_mask: 2,
            circuit: &[7; 16],
            inner: &ncmesh::protobuf::Record {
                record_type: ncmesh::protobuf::RECORD_READY,
                sender: 1,
                session: &[7; 48],
                number: 123,
                sealed: &[42; 16],
            }
            .encode(),
        }
        .encode(),
    )
    .unwrap();
    let path = ConnectionPath {
        transport: Transport::RelayTcp,
        local: None,
        remote: Some("[::1]:443".parse().unwrap()),
        trace: Some(trace),
        ..path
    };
    fs.update_mesh_path(path.clone(), None).await.unwrap();
    fs.update_mesh_path(path.clone(), None).await.unwrap();
    let sample = ncmesh::service::PeerStatus {
        peer_id: peer,
        connected: true,
        is_initiator: false,
        floor: 1,
        transport: None,
        relay_trace: Some(trace),
        rtt_ms: Some(0),
        loss_bp: Some(137),
    };
    fs.update_mesh_path(path.clone(), Some(&sample))
        .await
        .unwrap();
    let live = fs.resolve(crate::LIVE_CONNECTIONS_QUEUE);
    assert!(matches!(
        fs.ensure_queue_exists_for_write(&live).await,
        Err(Error::ReservedQueue)
    ));
    assert!(matches!(
        fs.enqueue(&live, Bytes::new()).await,
        Err(Error::ReservedQueue)
    ));
    let (tx, mut rx) = mpsc::channel(2);
    assert!(!fs
        .read(&live, ReadPosition::Absolute(UintN::zero()), 0, 1, tx)
        .await
        .unwrap());
    let row = Event::decode(rx.recv().await.unwrap().data).unwrap();
    assert_eq!(row.kind(), Kind::Live);
    assert_eq!(row.rtt_ms(), Some(0));
    assert_eq!(row.loss_bp(), Some(137));
    assert!(rx.recv().await.is_none());
    let active = fs.connections().pop().unwrap();
    assert_eq!(row.connection_id(), active.id);
    assert_eq!(row.local_stamp_ns(), active.opened_ns);
    assert_eq!(active.path, path);
    assert_eq!(active.service, Service::WebSocket);
    fs.close().await.unwrap();
    assert!(fs.connections().is_empty());
    drop(guard);
    drop(fs);
    let fs = NormFS::new(dir.path().to_owned(), NormFsSettings::default())
        .await
        .unwrap();
    let log = events(&fs, 4).await;
    assert_eq!(
        fs.get_last_id(&fs.resolve(CONNECTIONS_QUEUE))
            .unwrap()
            .to_u64(),
        Ok(3)
    );
    assert_eq!(
        log.iter().map(Event::kind).collect::<Vec<_>>(),
        [
            Kind::Connected,
            Kind::Upgraded,
            Kind::PathChanged,
            Kind::Disconnected
        ]
    );
    assert_eq!(log[0].transport(), Transport::DirectUdp);
    assert_eq!(log[0].service(), Service::Http);
    assert_eq!(log[1].service(), Service::WebSocket);
    for entry in &log {
        assert_eq!(entry.connection_id(), active.id);
        assert_eq!(entry.local_id(), fs.get_mesh_peer_id().as_bytes());
        assert_eq!(entry.peer_id(), peer.as_bytes());
        assert_eq!(entry.stream_id(), u64::MAX);
        assert_eq!(entry.virtual_port(), 2);
    }
    let end = &log[3];
    assert_eq!(end.close_reason(), CloseReason::ServerStopped);
    assert!(end.local().is_empty());
    assert_eq!(end.remote(), "[::1]:443");
    assert_eq!(end.transport(), Transport::RelayTcp);
    assert_eq!(
        end.via(),
        trace.hops().flat_map(|h| h.id).collect::<Vec<_>>()
    );
    assert_eq!(end.tcp_mask(), 2);
    assert_eq!(end.loss_bp(), Some(137));
    assert_eq!(end.rtt_ms(), Some(0));
    assert_eq!(log[0].rtt_ms(), None);
    fs.close().await.unwrap();
}

#[tokio::test]
async fn queued_reconnect_keeps_each_sessions_own_endpoint_and_close_code() {
    use crate::server::mesh::MeshConfig;
    use ncmesh::service::{MeshService, MeshServiceConfig};
    use ncmesh::stream::MeshStreamMux;
    use ncmesh::MeshAddress;

    timeout(Duration::from_secs(15), async {
        let dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(
            NormFS::new(dir.path().to_owned(), NormFsSettings::default())
                .await
                .unwrap(),
        );
        let local = "127.0.0.1:0".parse().unwrap();
        let host = MeshConfig::new(local).bind(fs.clone()).await.unwrap();
        let station = host.mux().handle();
        let target = station.local_node_id();
        let mut endpoints = Vec::new();

        // Both sessions start and end before the server starts draining
        // changes. A lookup by peer ID at read time can no longer find either.
        for code in [Some(0), None] {
            let cfg = MeshServiceConfig::new(dir.path().join("peer"), local);
            let (peer, rx, worker) = MeshService::start(cfg).await.unwrap();
            let id = peer.local_node_id();
            endpoints.push((id, peer.local_addr().to_string()));
            let (mux, _) = MeshStreamMux::new(peer.clone(), rx);
            peer.connect_address(
                MeshAddress::new(target).with_direct_addrs([station.local_addr()]),
            )
            .await
            .unwrap();
            mux.wait_peer_connected(target, Duration::from_secs(5))
                .await
                .unwrap();
            host.mux()
                .wait_peer_connected(id, Duration::from_secs(5))
                .await
                .unwrap();
            if let Some(n) = code {
                peer.close_peer(target, n).await.unwrap();
            } else {
                station.close_peer(id, 17).await.unwrap();
            }
            while station.peer_status(id).await.is_some_and(|s| s.connected) {
                tokio::task::yield_now().await;
            }
            mux.shutdown().await;
            peer.shutdown().await;
            worker.await.unwrap();
        }
        assert_eq!(endpoints[0].0, endpoints[1].0);

        let (stop, done) = tokio::sync::oneshot::channel();
        let task =
            tokio::spawn(host.run_until(async { done.await.map_err(std::io::Error::other) }));
        let log = fs.resolve(CONNECTIONS_QUEUE);
        while !fs.get_last_id(&log).is_ok_and(|id| id >= UintN::from(3u64)) {
            tokio::task::yield_now().await;
        }
        let rows = events(&fs, 4).await;
        assert!(fs.connections().is_empty());
        assert_ne!(rows[0].connection_id(), rows[2].connection_id());
        let (sessions, remainder) = rows.as_chunks::<2>();
        assert!(remainder.is_empty());
        assert_eq!(sessions.len(), endpoints.len());
        for ([open, close], (id, addr)) in sessions.iter().zip(endpoints) {
            assert_eq!(open.kind(), Kind::Connected);
            assert_eq!(close.kind(), Kind::Disconnected);
            assert_eq!(open.connection_id(), close.connection_id());
            assert_eq!(close.peer_id(), id.as_bytes());
            assert_eq!(close.remote(), addr);
        }
        assert_eq!(rows[1].peer_code(), Some(0));
        assert_eq!(rows[3].peer_code(), None);
        assert_ne!(rows[3].close_reason(), CloseReason::PeerClosed);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        fs.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_owner_records_one_close_and_memory_only_keeps_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let fs = Arc::new(
        NormFS::new(
            dir.path().to_owned(),
            NormFsSettings {
                system_queue: false,
                queue_settings: QueueSettings::default().with_default_persist(Persist::MEMORY),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let queue = fs.resolve(CONNECTIONS_QUEUE);
    let task = tokio::spawn({
        let fs = fs.clone();
        async move {
            let _guard = fs
                .socket_connected(Service::WebSocket, None, None)
                .await
                .unwrap();
            std::future::pending::<()>().await
        }
    });
    let _ = events(&fs, 1).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let log = events(&fs, 2).await;
    assert_eq!(log[0].kind(), Kind::Connected);
    assert_eq!(log[1].kind(), Kind::Disconnected);
    assert_eq!(log[1].close_reason(), CloseReason::Unspecified);
    assert_eq!(log[1].peer_code(), None);
    assert_eq!(log[0].connection_id(), log[1].connection_id());
    assert!(fs.connections().is_empty());
    fs.close().await.unwrap();
    assert!(!queue.to_store_path(dir.path(), &UintN::from(1u64)).exists());
}

#[test]
fn malformed_connection_records_are_errors() {
    for data in [
        &[0x12, 2, 42][..],
        &[0x42, 3, 0x12, 1, 255],
        &[0x42, 3, 0x1a, 1, 255],
        &[0x42, 0, 0x42, 0],
        &[0x4a, 0, 0x4a, 0],
    ] {
        assert!(Event::decode(Bytes::copy_from_slice(data)).is_err());
    }
}
