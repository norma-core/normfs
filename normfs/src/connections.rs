//! Connection lifecycle of the hosted services. One instance owns both
//! the current list and the ordered, server-written connection queue.
use crate::proto::connections::{encode, Kind};
pub use crate::proto::connections::{CloseReason, Service, Transport};
use crate::{NormFS, Persist, Placer, PoolKind, QueueConfig, QueueId};
use ncmesh::service::{MeshHandle, PeerStatus, TransportKind};
use ncmesh::stream::MeshStream;
use ncmesh::{NodeId, RelayTrace};
use normfs_time::Stamp;
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot, OnceCell};
use tokio::task::JoinHandle;

pub const CONNECTIONS_QUEUE: &str = "normfs/connections";
/// Finite read-only view. Every read enumerates a fresh snapshot from
/// zero, so a client can inspect the live set even after log rotation.
pub const LIVE_CONNECTIONS_QUEUE: &str = "normfs/connections/live";

pub(crate) fn queue_config(default: QueueConfig, cloud: bool) -> QueueConfig {
    // Even in cloud-direct mode the server needs to log the connections
    // made while the bucket is unreachable.
    let persist = if default.persist.is_memory() {
        Persist::MEMORY
    } else {
        Persist {
            cloud,
            ..Persist::WAL_STORE
        }
    };
    QueueConfig {
        pool: PoolKind::Passive,
        persist,
        ..default
    }
}

/// Last observed inbound path. The source ID comes from the authenticated
/// session, never from a client label, forwarding header or relay address.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConnectionPath {
    pub transport: Transport,
    pub remote: Option<SocketAddr>,
    pub local: Option<SocketAddr>,
    pub peer_id: Option<NodeId>,
    pub local_id: Option<NodeId>,
    pub trace: Option<RelayTrace>,
}

impl ConnectionPath {
    fn socket(remote: Option<SocketAddr>, local: Option<SocketAddr>) -> Self {
        Self {
            transport: Transport::Tcp,
            remote,
            local,
            ..Self::default()
        }
    }

    pub(crate) fn mesh(
        handle: &MeshHandle,
        peer: NodeId,
        transport: Option<&TransportKind>,
        trace: Option<RelayTrace>,
    ) -> Self {
        let (transport, remote) = match transport {
            Some(TransportKind::Direct(addr)) => (Transport::DirectUdp, Some(*addr)),
            Some(TransportKind::Relayed { relay, .. }) => (Transport::RelayUdp, Some(*relay)),
            Some(TransportKind::RelayedTcp { relay, .. }) => (Transport::RelayTcp, Some(*relay)),
            None => (Transport::Unknown, None),
        };
        Self {
            transport,
            remote,
            local: (transport != Transport::RelayTcp).then(|| handle.local_addr()),
            peer_id: Some(peer),
            local_id: Some(handle.local_node_id()),
            trace,
        }
    }

    pub(crate) fn from_status(handle: &MeshHandle, status: &PeerStatus) -> Self {
        Self::mesh(
            handle,
            status.peer_id,
            status.transport.as_ref(),
            status.relay_trace,
        )
    }
}

/// A snapshot of one connection. Multiple streams may share a Mesh session.
#[derive(Clone, Debug)]
pub struct ConnectionInfo {
    pub id: [u8; 16],
    pub service: Service,
    pub opened_ns: u64,
    pub duration_ns: u64,
    pub stream_id: Option<u64>,
    pub virtual_port: Option<u16>,
    pub path: ConnectionPath,
    pub rtt_ms: Option<u64>,
    pub loss_bp: Option<u32>,
}

struct Active {
    info: ConnectionInfo,
    start: u64,
}

impl Active {
    fn snapshot(&self, stamp: Stamp) -> ConnectionInfo {
        let mut info = self.info.clone();
        info.duration_ns = stamp.monotonic_stamp_ns.saturating_sub(self.start);
        info
    }
}

struct Change {
    info: ConnectionInfo,
    kind: Kind,
    stamp: u64,
    close: CloseReason,
    code: u8,
    done: Option<oneshot::Sender<()>>,
}

#[derive(Default)]
struct Registry {
    active: BTreeMap<[u8; 16], Active>,
    tx: Option<mpsc::UnboundedSender<Change>>,
    task: Option<JoinHandle<io::Result<()>>>,
    stopped: bool,
}

impl Registry {
    fn send(
        &self,
        info: ConnectionInfo,
        kind: Kind,
        stamp: Stamp,
    ) -> io::Result<oneshot::Receiver<()>> {
        let (done, rx) = oneshot::channel();
        self.tx
            .as_ref()
            .ok_or_else(closing)?
            .send(Change {
                info,
                kind,
                stamp: stamp.local_stamp_ns,
                close: CloseReason::Unspecified,
                code: 0,
                done: Some(done),
            })
            .map_err(|_| closing())?;
        Ok(rx)
    }

    fn remove(&mut self, id: &[u8; 16], close: CloseReason, code: u8) {
        let Some(active) = self.active.remove(id) else {
            return;
        };
        let stamp = Stamp::now();
        if let Some(tx) = &self.tx {
            // Drop cannot wait on a full channel. Each accepted connection
            // can enqueue only one such close. New opens await the writer.
            let _ = tx.send(Change {
                info: active.snapshot(stamp),
                kind: Kind::Disconnected,
                stamp: stamp.local_stamp_ns,
                close,
                code,
                done: None,
            });
        }
    }
}

fn closing() -> io::Error {
    io::Error::other("connection log closed")
}

async fn write(
    queue: QueueId,
    placer: Placer,
    max_record: usize,
    mut rx: mpsc::UnboundedReceiver<Change>,
) -> io::Result<()> {
    while let Some(change) = rx.recv().await {
        let data = encode(
            &change.info,
            change.kind,
            change.stamp,
            change.close,
            change.code,
        )
        .map_err(io::Error::other)?;
        if data.len() > max_record {
            return Err(io::Error::other(
                "connection event exceeds passive page capacity",
            ));
        }
        if placer.append(&queue, data).await.is_none() {
            return Err(io::Error::other("could not append connection event"));
        }
        if let Some(tx) = change.done {
            let _ = tx.send(());
        }
    }
    Ok(())
}

pub(crate) struct Log {
    pub(crate) queue: QueueId,
    pub(crate) live: QueueId,
    ready: OnceCell<()>,
    state: Arc<Mutex<Registry>>,
}

impl Log {
    pub(crate) fn new(queue: QueueId, live: QueueId) -> Self {
        Self {
            queue,
            live,
            ready: OnceCell::new(),
            state: Arc::default(),
        }
    }

    pub(crate) async fn start(&self, fs: &NormFS) -> io::Result<()> {
        self.ready
            .get_or_try_init(|| async {
                fs.ensure_queue_exists_for_write(&self.queue)
                    .await
                    .map_err(io::Error::other)?;
                let max = normfs_wal::max_record_len(fs.page_size_for(&self.queue))
                    .min(fs.settings.max_memory_usage);
                let mut state = self.state.lock().unwrap();
                if state.stopped {
                    return Err(closing());
                }
                let (tx, rx) = mpsc::unbounded_channel();
                state.tx = Some(tx);
                state.task = Some(tokio::spawn(write(
                    self.queue.clone(),
                    fs.placer.clone(),
                    max,
                    rx,
                )));
                Ok(())
            })
            .await
            .map(|_| ())
    }

    pub(crate) async fn stop(&self) -> io::Result<()> {
        let task = {
            let mut state = self.state.lock().unwrap();
            state.stopped = true;
            while let Some(&id) = state.active.keys().next() {
                state.remove(&id, CloseReason::ServerStopped, 0);
            }
            state.tx.take();
            state.task.take()
        };
        if let Some(task) = task {
            task.await.map_err(io::Error::other)??;
        }
        Ok(())
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        state.tx.take();
        if let Some(task) = state.task.take() {
            task.abort();
        }
    }
}

/// Keep this guard in the task that owns the connection, including across
/// an HTTP upgrade. Cancellation or an early error still records a close.
pub struct Connection {
    id: [u8; 16],
    reason: CloseReason,
    code: u8,
    state: Arc<Mutex<Registry>>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap()
            .remove(&self.id, self.reason, self.code);
    }
}

impl Connection {
    /// Record the reason when the hosting service observed it. Dropping
    /// the guard alone still records a close without inventing a reason.
    pub fn finish(mut self, reason: CloseReason) {
        self.reason = reason;
    }

    pub(crate) fn peer_closed(mut self, code: u8) {
        self.reason = CloseReason::PeerClosed;
        self.code = code;
    }

    #[cfg(feature = "websocket")]
    pub(crate) async fn upgrade(&mut self) -> io::Result<()> {
        let ack = {
            let mut state = self.state.lock().unwrap();
            let active = state.active.get_mut(&self.id).ok_or_else(closing)?;
            if active.info.service == Service::WebSocket {
                return Ok(());
            }
            let stamp = Stamp::now();
            active.info.service = Service::WebSocket;
            let info = active.snapshot(stamp);
            state.send(info, Kind::Upgraded, stamp)?
        };
        ack.await.map_err(|_| closing())
    }
}

impl NormFS {
    /// All active server connections, including idle Mesh sessions. Reading
    /// the snapshot does not open a queue or emit another connection event.
    pub fn connections(&self) -> Vec<ConnectionInfo> {
        let state = self.connection_log.state.lock().unwrap();
        let now = Stamp::now();
        let mut rows: Vec<_> = state.active.values().map(|a| a.snapshot(now)).collect();
        rows.sort_by_key(|r| r.opened_ns);
        rows
    }

    pub(crate) async fn read_connections(
        &self,
        position: crate::ReadPosition,
        limit: u64,
        step: u64,
        sender: mpsc::Sender<crate::ReadEntry>,
    ) -> Result<bool, crate::Error> {
        let rows = self.connections();
        let offset = position.offset().to_u64().unwrap_or(u64::MAX) as usize;
        let start = match position {
            crate::ReadPosition::Absolute(_) => offset,
            crate::ReadPosition::ShiftFromTail(_) => {
                rows.len().saturating_sub(1).saturating_sub(offset)
            }
        };
        let take = if limit == 0 {
            rows.len()
        } else {
            limit as usize
        };
        for (index, row) in rows
            .iter()
            .enumerate()
            .skip(start)
            .step_by(usize::try_from(step).unwrap_or(usize::MAX).max(1))
            .take(take)
        {
            let bytes = encode(row, Kind::Live, row.opened_ns, CloseReason::Unspecified, 0)
                .map_err(|e| crate::Error::Io(io::Error::other(e)))?;
            let entry = crate::ReadEntry::new(
                crate::UintN::from(index as u64),
                bytes,
                crate::DataSource::Memory,
            );
            if sender.send(entry).await.is_err() {
                break;
            }
        }
        Ok(false)
    }

    pub(crate) async fn connected(
        &self,
        service: Service,
        path: ConnectionPath,
        stream: Option<(u64, u16)>,
        status: Option<&PeerStatus>,
    ) -> io::Result<Connection> {
        let log = &self.connection_log;
        log.start(self).await?;
        let mut id = [0; 16];
        ncmesh::random_bytes(&mut id).map_err(io::Error::other)?;
        let ack = {
            let mut state = log.state.lock().unwrap();
            let stamp = Stamp::now();
            let info = ConnectionInfo {
                id,
                service,
                path,
                opened_ns: stamp.local_stamp_ns,
                duration_ns: 0,
                stream_id: stream.map(|s| s.0),
                virtual_port: stream.map(|s| s.1),
                rtt_ms: status.and_then(|s| s.rtt_ms),
                loss_bp: status.and_then(|s| s.loss_bp),
            };
            let ack = state.send(info.clone(), Kind::Connected, stamp)?;
            state.active.insert(
                id,
                Active {
                    info,
                    start: stamp.monotonic_stamp_ns,
                },
            );
            ack
        };
        let guard = Connection {
            id,
            reason: CloseReason::Unspecified,
            code: 0,
            state: log.state.clone(),
        };
        ack.await.map_err(|_| closing())?;
        Ok(guard)
    }

    pub(crate) async fn socket_connected(
        &self,
        service: Service,
        remote: Option<SocketAddr>,
        local: Option<SocketAddr>,
    ) -> io::Result<Connection> {
        self.connected(service, ConnectionPath::socket(remote, local), None, None)
            .await
    }

    /// Register a hosted stream on the same endpoint as the queue service.
    pub async fn track_mesh_stream(
        &self,
        handle: &MeshHandle,
        stream: &MeshStream,
        port: u16,
        service: Service,
    ) -> io::Result<Connection> {
        self.connection_log.start(self).await?;
        let peer = stream.peer_id();
        let status = handle.peer_status(peer).await.filter(|s| s.connected);
        let path = match &status {
            Some(s) => {
                let path = ConnectionPath::from_status(handle, s);
                // The first READY_ACK can supply a report after PeerConnected.
                // Keep it for a session that closes before the next status poll.
                self.update_mesh_path(path.clone(), Some(s)).await?;
                path
            }
            None => ConnectionPath::mesh(handle, peer, None, None),
        };
        self.connected(
            service,
            path,
            Some((stream.stream_id(), port)),
            status.as_ref(),
        )
        .await
    }

    pub(crate) async fn update_mesh_path(
        &self,
        path: ConnectionPath,
        status: Option<&PeerStatus>,
    ) -> io::Result<()> {
        let last = {
            let mut state = self.connection_log.state.lock().unwrap();
            let mut changed = Vec::new();
            let now = Stamp::now();
            for active in state.active.values_mut() {
                let info = &mut active.info;
                if (info.path.local_id, info.path.peer_id) != (path.local_id, path.peer_id) {
                    continue;
                }
                info.rtt_ms = status.and_then(|s| s.rtt_ms);
                info.loss_bp = status.and_then(|s| s.loss_bp);
                // Changing probe statistics must not create a queue record.
                if info.path != path {
                    info.path = path.clone();
                    changed.push(active.snapshot(now));
                }
            }
            let mut last = None;
            for snapshot in changed {
                last = Some(state.send(snapshot, Kind::PathChanged, now)?);
            }
            last
        };
        if let Some(rx) = last {
            rx.await.map_err(|_| closing())?;
        }
        Ok(())
    }
}
