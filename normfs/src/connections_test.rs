use crate::connections::{ClientTransport, CloseReason, ConnectionPath, Service, Transport};
use crate::proto::connections::{Event, Kind};
use crate::{
    Error, NormFS, NormFsSettings, Persist, QueueSettings, ReadPosition, UintN, CONNECTIONS_QUEUE,
};
use bytes::Bytes;
use ncmesh::service::PeerState;
use ncmesh::NodeId;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

async fn tail(fs: &NormFS) -> Event {
    let queue = fs.resolve(CONNECTIONS_QUEUE);
    let (tx, mut rx) = mpsc::channel(2);
    assert!(!fs
        .read(&queue, ReadPosition::ShiftFromTail(UintN::zero()), 1, 1, tx)
        .await
        .unwrap());
    let last = rx.recv().await.unwrap();
    assert!(rx.recv().await.is_none());
    Event::decode(last.data).unwrap()
}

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
    let (a, b) = tokio::join!(fs.start_connection_log(), fs.start_connection_log());
    a.unwrap();
    b.unwrap();
    let server = crate::server::Server::new("0.0.0.0:0".parse().unwrap(), fs.clone())
        .await
        .unwrap();
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], server.local_addr().unwrap().port()));
    let task = tokio::spawn(async move { server.run().await });
    let a = tokio::net::TcpStream::connect(addr).await.unwrap();
    let b = tokio::net::TcpStream::connect(addr).await.unwrap();
    let src = [a.local_addr().unwrap(), b.local_addr().unwrap()];
    let opened = events(&fs, 3).await;
    assert_eq!(opened[0].kind(), Kind::Started);
    assert_eq!(opened[0].active_count(), 0);
    assert!(opened.iter().all(|e| e.startup_offset() == [0]));
    assert!(opened[0].connection_id().is_empty());
    assert_eq!(opened[0].service(), Service::Unspecified);
    assert!(opened[0].local_stamp_ns() > 0);
    assert_ne!(opened[1].connection_id(), opened[2].connection_id());
    for (index, row) in opened[1..].iter().enumerate() {
        assert_eq!(row.kind(), Kind::Connected);
        assert_eq!(row.active_count(), index as u32 + 1);
        assert!(src.iter().any(|addr| row.remote() == addr.to_string()));
        assert_eq!(row.local(), addr.to_string());
        assert!(row.peer_id().is_empty());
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
    let closed = events(&fs, 5).await;
    assert_eq!(closed[3].active_count(), 1);
    assert_eq!(closed[4].active_count(), 0);
    fs.close().await.unwrap();
    drop(fs);
    let fs = new_fs().await.unwrap();
    fs.start_connection_log().await.unwrap();
    let records = events(&fs, 6).await;
    assert_eq!(records[5].kind(), Kind::Started);
    assert_eq!(records[5].active_count(), 0);
    assert_eq!(records[5].startup_offset(), [5]);
    assert_eq!(records[0].app_start_id(), records[5].app_start_id());
    assert_ne!(records[0].startup_offset(), records[5].startup_offset());
    for row in &opened[1..] {
        let changes = records
            .iter()
            .filter(|e| e.connection_id() == row.connection_id())
            .collect::<Vec<_>>();
        assert_eq!(changes.len(), 2);
        assert_eq!(changes[0].kind(), Kind::Connected);
        assert_eq!(changes[1].kind(), Kind::Disconnected);
        assert_eq!(changes[1].close_reason(), CloseReason::EndOfStream);
        assert_eq!(changes[0].duration_ns(), 0);
        assert_eq!(changes[0].stamp(), row.stamp());
        assert_eq!(
            changes[1].duration_ns(),
            changes[1].monotonic_stamp_ns() - row.monotonic_stamp_ns()
        );
        for event in changes {
            assert_eq!(event.service(), Service::NormFs);
            assert_eq!(event.transport(), Transport::Tcp);
            assert_eq!(event.remote(), row.remote());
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
    assert_eq!(tail(&fs).await.active_count(), 1);
    guard.upgrade().await.unwrap();
    let upgraded = tail(&fs).await;
    assert_eq!(upgraded.kind(), Kind::Upgraded);
    assert_eq!(upgraded.active_count(), 1);
    let trace = ncmesh::RelayTrace::from_forward(
        &ncmesh::protobuf::Forward {
            ttl: 1,
            via: &[
                1, 2, 3, 4, 5, 6, 7, 8, 2, 2, 3, 4, 5, 6, 7, 8, 3, 2, 3, 4, 5, 6, 7, 8,
            ],
            tcp_mask: 2,
            client_transport: ncmesh::protobuf::CLIENT_TRANSPORT_WEBRTC,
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
        state: PeerState::Connected,
        next_auth_retry_ms: None,
        is_initiator: false,
        floor: 1,
        transport: None,
        relay_url: None,
        relay_trace: Some(trace),
        rtt_ms: Some(0),
        loss_bp: Some(137),
    };
    fs.update_mesh_path(path.clone(), Some(&sample))
        .await
        .unwrap();
    for rtt_ms in [1, 2, 3, 10] {
        let changed = ncmesh::service::PeerStatus {
            rtt_ms: Some(rtt_ms),
            ..sample.clone()
        };
        fs.update_mesh_path(path.clone(), Some(&changed))
            .await
            .unwrap();
    }
    let before_close = events(&fs, 5).await;
    let row = &before_close[4];
    assert_eq!(row.kind(), Kind::Status);
    assert_eq!(tail(&fs).await.active_count(), 1);
    assert_eq!(row.active_count(), 1);
    assert_eq!(row.rtt_ms(), Some(0));
    assert_eq!(row.loss_bp(), Some(137));
    assert_eq!(row.service(), Service::WebSocket);
    assert_eq!(row.connection_id(), before_close[1].connection_id());
    fs.close().await.unwrap();
    drop(guard);
    drop(fs);
    let fs = NormFS::new(dir.path().to_owned(), NormFsSettings::default())
        .await
        .unwrap();
    let log = events(&fs, 6).await;
    assert_eq!(
        fs.get_last_id(&fs.resolve(CONNECTIONS_QUEUE))
            .unwrap()
            .to_u64(),
        Ok(5)
    );
    assert_eq!(
        log.iter().map(Event::kind).collect::<Vec<_>>(),
        [
            Kind::Started,
            Kind::Connected,
            Kind::Upgraded,
            Kind::PathChanged,
            Kind::Status,
            Kind::Disconnected
        ]
    );
    for event in &log {
        assert_eq!(event.app_start_id(), normfs_time::app_start_id());
        assert!(event.local_stamp_ns() > 0);
        assert!(event.monotonic_stamp_ns() >= log[0].monotonic_stamp_ns());
    }
    let log = &log[1..];
    assert_eq!(log[0].transport(), Transport::DirectUdp);
    for entry in &log[..2] {
        assert_eq!(entry.client_transport(), ClientTransport::Unknown);
    }
    for entry in &log[2..] {
        assert_eq!(entry.client_transport(), ClientTransport::WebRtc);
        assert_eq!(entry.transport(), Transport::RelayTcp);
    }
    assert_eq!(log[0].service(), Service::Http);
    assert_eq!(log[1].service(), Service::WebSocket);
    for entry in log {
        assert_eq!(entry.startup_offset(), [0]);
        assert_eq!(entry.connection_id(), row.connection_id());
        assert_eq!(entry.local_id(), fs.get_mesh_peer_id().as_bytes());
        assert_eq!(entry.peer_id(), peer.as_bytes());
        assert_eq!(entry.stream_id(), u64::MAX);
        assert_eq!(entry.virtual_port(), 2);
    }
    let end = &log[4];
    assert_eq!(end.active_count(), 0);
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
    assert_eq!(end.rtt_ms(), Some(10));
    assert_eq!(log[0].rtt_ms(), None);
    fs.close().await.unwrap();
}

#[tokio::test]
async fn queued_reconnect_keeps_each_sessions_own_endpoint_and_close_code() {
    use crate::server::mesh::MeshConfig;
    use ncmesh::service::{MeshService, MeshServiceConfig};
    use ncmesh::stream::MeshStreamMux;
    use ncmesh::MeshAddress;

    const BUDGET: Duration = Duration::from_secs(15);
    timeout(BUDGET, async {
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
        for address in [host.invite().clone(), MeshAddress::new(target)] {
            let cfg = MeshServiceConfig::new(dir.path().join("peer"), local);
            let (peer, rx, worker) = MeshService::start(cfg).await.unwrap();
            let id = peer.local_node_id();
            endpoints.push((id, peer.local_addr().to_string()));
            let (mux, _) = MeshStreamMux::new(peer.clone(), rx);
            peer.connect_address(address.with_direct_addrs([station.local_addr()]))
                .await
                .unwrap();
            tokio::try_join!(
                mux.wait_peer_connected(target, BUDGET),
                host.mux().wait_peer_connected(id, BUDGET),
            )
            .unwrap();
            if endpoints.len() == 2 {
                station.close_peer(id, 17).await.unwrap();
            }
            // Shutdown sends an authenticated CLOSE(0) on the first session.
            // Leaving the old socket running lets it redial before the restart.
            peer.shutdown().await;
            worker.await.unwrap();
            mux.shutdown().await;
            while station.peer_status(id).await.is_some_and(|s| s.connected) {
                tokio::task::yield_now().await;
            }
        }
        assert_eq!(endpoints[0].0, endpoints[1].0);

        let (stop, done) = tokio::sync::oneshot::channel();
        let task =
            tokio::spawn(host.run_until(async { done.await.map_err(std::io::Error::other) }));
        let log = fs.resolve(CONNECTIONS_QUEUE);
        while !fs.get_last_id(&log).is_ok_and(|id| id >= UintN::from(4u64)) {
            tokio::task::yield_now().await;
        }
        let records = events(&fs, 5).await;
        assert_eq!(records[0].kind(), Kind::Started);
        let rows = &records[1..];
        assert_eq!(rows.last().unwrap().active_count(), 0);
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
    fs.start_connection_log().await.unwrap();
    let task = tokio::spawn({
        let fs = fs.clone();
        async move {
            let _guard = fs
                .track_socket(Service::WebSocket, None, None)
                .await
                .unwrap();
            std::future::pending::<()>().await
        }
    });
    let _ = events(&fs, 2).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let records = events(&fs, 3).await;
    assert_eq!(records[0].kind(), Kind::Started);
    let log = &records[1..];
    assert_eq!(log[0].kind(), Kind::Connected);
    assert_eq!(log[1].kind(), Kind::Disconnected);
    assert_eq!(log[1].close_reason(), CloseReason::Unspecified);
    assert_eq!(log[1].peer_code(), None);
    assert_eq!(log[0].connection_id(), log[1].connection_id());
    assert_eq!(log[1].active_count(), 0);
    fs.close().await.unwrap();
    assert!(!queue.to_store_path(dir.path(), &UintN::from(1u64)).exists());
}

#[tokio::test]
async fn settled_measurement_is_reported_once_after_rate_limit_expires() {
    let dir = tempfile::tempdir().unwrap();
    let fs = NormFS::new(dir.path().to_owned(), NormFsSettings::default())
        .await
        .unwrap();
    let peer = NodeId([5; 48]);
    let path = ConnectionPath {
        transport: Transport::DirectUdp,
        peer_id: Some(peer),
        local_id: Some(fs.get_mesh_peer_id()),
        ..Default::default()
    };
    let mut sample = ncmesh::service::PeerStatus {
        peer_id: peer,
        connected: true,
        state: PeerState::Connected,
        next_auth_retry_ms: None,
        is_initiator: false,
        floor: 1,
        transport: None,
        relay_url: None,
        relay_trace: None,
        rtt_ms: Some(12),
        loss_bp: Some(25),
    };
    let guard = fs
        .connected(Service::MeshSession, path.clone(), None, Some(&sample))
        .await
        .unwrap();
    sample.rtt_ms = Some(27);
    fs.update_mesh_path(path, Some(&sample)).await.unwrap();
    let mut stamp = normfs_time::Stamp::now();
    fs.report_measurements(stamp).unwrap();
    stamp.monotonic_stamp_ns += 60_000_000_000;
    stamp.local_stamp_ns -= 1_000_000_000;
    let observed = stamp;
    fs.report_measurements(stamp).unwrap();
    stamp.monotonic_stamp_ns += 60_000_000_000;
    fs.report_measurements(stamp).unwrap();
    drop(guard);
    let log = events(&fs, 4).await;
    assert_eq!(log[1].rtt_ms(), Some(12));
    assert_eq!(log[2].kind(), Kind::Status);
    assert_eq!(log[2].local_stamp_ns(), observed.local_stamp_ns);
    assert_eq!(log[2].monotonic_stamp_ns(), observed.monotonic_stamp_ns);
    assert_eq!(log[2].app_start_id(), observed.app_start_id);
    assert_eq!(
        log[2].duration_ns(),
        observed.monotonic_stamp_ns - log[1].monotonic_stamp_ns()
    );
    assert_eq!(log[2].rtt_ms(), Some(27));
    assert_eq!(log[3].kind(), Kind::Disconnected);
    fs.close().await.unwrap();
}

#[tokio::test]
async fn tail_points_to_this_run_and_follow_replays_then_tracks_new_connections() {
    let dir = tempfile::tempdir().unwrap();
    let open = || NormFS::new(dir.path().to_owned(), NormFsSettings::default());
    let fs = open().await.unwrap();

    // Cross a one-byte queue ID boundary before restarting.
    for _ in 0..129 {
        fs.track_socket(Service::Http, None, None)
            .await
            .unwrap()
            .finish(CloseReason::EndOfStream);
    }
    fs.close().await.unwrap();
    drop(fs);
    let fs = open().await.unwrap();
    fs.start_connection_log().await.unwrap();

    // Opening and closing a durable store can spend the whole deadline in
    // file syncs. Time the tail read, replay and live updates together.
    timeout(Duration::from_secs(10), async {
        let startup = tail(&fs).await;
        assert_eq!(startup.kind(), Kind::Started);
        assert_eq!(startup.active_count(), 0);
        assert_eq!(startup.startup_offset(), [3, 1]);

        let a = fs.track_socket(Service::NormFs, None, None).await.unwrap();
        let latest = tail(&fs).await;
        assert_eq!(latest.active_count(), 1);
        assert_eq!(latest.startup_offset(), startup.startup_offset());
        let raw = latest.startup_offset();
        let start = UintN::read_value_from_slice(raw, raw.len()).unwrap();

        // A second socket arrives between reading the tail and subscribing.
        let b = fs
            .track_socket(Service::WebSocket, None, None)
            .await
            .unwrap();
        let queue = fs.resolve(CONNECTIONS_QUEUE);
        let (tx, mut rx) = mpsc::channel(8);
        assert!(fs
            .read(&queue, ReadPosition::Absolute(start), 0, 1, tx)
            .await
            .unwrap());
        drop(a);
        drop(b);
        for (index, (kind, active)) in [
            (Kind::Started, 0),
            (Kind::Connected, 1),
            (Kind::Connected, 2),
            (Kind::Disconnected, 1),
            (Kind::Disconnected, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let entry = rx.recv().await.unwrap();
            assert_eq!(entry.id, UintN::from(259 + index as u64));
            let event = Event::decode(entry.data).unwrap();
            assert_eq!(event.kind(), kind);
            assert_eq!(event.active_count(), active);
            assert_eq!(event.startup_offset(), raw);
        }
        let latest = tail(&fs).await;
        assert_eq!(latest.kind(), Kind::Disconnected);
        assert_eq!(latest.active_count(), 0);
        assert_eq!(latest.startup_offset(), raw);
    })
    .await
    .expect("connection subscription stalled");
    fs.close().await.unwrap();
}

#[test]
fn startup_keeps_the_station_stamp_separate_from_the_queue_offset() {
    let stamp = normfs_time::Stamp {
        monotonic_stamp_ns: 130,
        local_stamp_ns: 42,
        app_start_id: 17,
    };
    let data = crate::proto::connections::started(stamp, &[3, 1]).unwrap();
    // Decode the same prefix as a Station record, independent of the event reader.
    assert_eq!(&data[..7], &[8, 130, 1, 16, 42, 24, 17]);
    let event = Event::decode(data).unwrap();
    assert_eq!(event.kind(), Kind::Started);
    assert_eq!(event.monotonic_stamp_ns(), stamp.monotonic_stamp_ns);
    assert_eq!(event.local_stamp_ns(), stamp.local_stamp_ns);
    assert_eq!(event.app_start_id(), stamp.app_start_id);
    assert_eq!(event.startup_offset(), [3, 1]);
}

#[test]
fn recorded_client_link_requires_agreement_with_the_first_hop() {
    use ClientTransport::{Tcp, Udp, Unknown, WebRtc};
    // A stored Event.path with one relay and a UDP link into the server.
    // Older entries have no client_transport field, only the TCP mask.
    for (mask, reported, expected) in [
        (0, None, Unknown),
        (1, None, Tcp),
        (1, Some(2), Tcp),
        (0, Some(1), Udp),
        (0, Some(3), WebRtc),
        (1, Some(3), Unknown),
        (0, Some(2), Unknown),
        (0, Some(99), Unknown),
    ] {
        let mut bytes = vec![
            0x82, 1, 14, 8, 3, 0x32, 8, 1, 2, 3, 4, 5, 6, 7, 8, 0x38, mask,
        ];
        if let Some(value) = reported {
            bytes[2] += 2;
            bytes.extend_from_slice(&[0x40, value]);
        }
        let event = Event::decode(bytes.into()).unwrap();
        assert_eq!(
            event.client_transport(),
            expected,
            "mask {mask}, report {reported:?}"
        );
        assert_eq!(event.transport(), Transport::RelayUdp);
    }
}

#[test]
fn malformed_connection_records_are_errors() {
    for data in [
        &[0x5a, 2, 42][..],
        &[0xaa, 1, 2, 42],
        &[0x82, 1, 3, 0x12, 1, 255],
        &[0x82, 1, 3, 0x1a, 1, 255],
        &[0x82, 1, 0, 0x82, 1, 0],
        &[0x8a, 1, 0, 0x8a, 1, 0],
    ] {
        assert!(Event::decode(Bytes::copy_from_slice(data)).is_err());
    }
}

#[tokio::test]
async fn rejected_duplicate_preserves_the_original_mesh_session_and_close_code() {
    use crate::server::mesh::{MeshAccess, MeshServer};
    use ncmesh::service::{MeshService, MeshServiceConfig, PeerEvent, PeerStatus, TransportKind};
    use ncmesh::stream::MeshStreamMux;

    let dir = tempfile::tempdir().unwrap();
    let fs = Arc::new(
        NormFS::new(dir.path().to_owned(), NormFsSettings::default())
            .await
            .unwrap(),
    );
    let cfg = MeshServiceConfig::new(dir.path().join("mesh"), "127.0.0.1:0".parse().unwrap());
    let (handle, messages, worker) = MeshService::start(cfg).await.unwrap();
    let (mux, _) = MeshStreamMux::new(handle.clone(), messages);
    let (tx, rx) = mpsc::channel(3);
    let server = MeshServer::new(&mux, fs.clone(), MeshAccess::All)
        .await
        .unwrap()
        .with_peer_events(rx);
    let peer_id = NodeId([5; 48]);
    let active_endpoint = "127.0.0.1:7001".parse().unwrap();
    tx.try_send(PeerEvent::Active(PeerStatus {
        peer_id,
        connected: true,
        state: PeerState::Connected,
        next_auth_retry_ms: None,
        is_initiator: false,
        floor: 1,
        transport: Some(TransportKind::Direct(active_endpoint)),
        relay_url: None,
        relay_trace: None,
        rtt_ms: None,
        loss_bp: None,
    }))
    .unwrap();
    tx.try_send(PeerEvent::DuplicateDetected {
        peer_id,
        active_endpoint,
        conflicting_endpoint: "127.0.0.1:7002".parse().unwrap(),
    })
    .unwrap();
    tx.try_send(PeerEvent::Closed {
        peer_id,
        peer_code: Some(17),
    })
    .unwrap();
    let task = tokio::spawn(server.run());
    let log = events(&fs, 3).await;
    assert_eq!(log[1].kind(), Kind::Connected);
    assert_eq!(log[1].active_count(), 1);
    assert_eq!(log[2].kind(), Kind::Disconnected);
    assert_eq!(log[2].connection_id(), log[1].connection_id());
    assert_eq!(log[2].remote(), active_endpoint.to_string());
    assert_eq!(log[2].peer_code(), Some(17));
    assert_eq!(log[2].active_count(), 0);

    drop(tx);
    assert_eq!(
        task.await.unwrap().unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
    mux.shutdown().await;
    handle.shutdown().await;
    worker.await.unwrap();
    fs.close().await.unwrap();
}
