//! Observe authenticated session changes independently of stream traffic.
//! Sampling also covers externally supplied muxes and refreshes RTT and loss.
use super::MeshAccess;
use crate::connections::{CloseReason, Connection, ConnectionPath, Service};
use crate::NormFS;
use ncmesh::service::{MeshHandle, PeerEvent, PeerStatus};
use ncmesh::NodeId;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration, MissedTickBehavior};

struct Session {
    connection: Connection,
    misses: u8,
    path: ConnectionPath,
    rtt: Option<u64>,
    loss: Option<u32>,
}

struct Sessions {
    fs: Arc<NormFS>,
    handle: MeshHandle,
    access: MeshAccess,
    active: BTreeMap<NodeId, Session>,
}

impl Sessions {
    async fn observe(&mut self, status: &PeerStatus) -> io::Result<()> {
        let peer = status.peer_id;
        if !status.connected || !self.access.allows(peer) {
            return Ok(());
        }
        let path = ConnectionPath::from_status(&self.handle, status);
        let rtt = status.rtt_ms;
        let loss = status.loss_bp;
        if let Some(session) = self.active.get_mut(&peer) {
            session.misses = 0;
            if session.path == path && (session.rtt, session.loss) == (rtt, loss) {
                return Ok(());
            }
            session.path = path.clone();
            session.rtt = rtt;
            session.loss = loss;
        } else {
            // Opening the session can wait for storage. Update any streams
            // already present first, so that a later stream's fresh READY_ACK
            // report cannot be overwritten by this older observation.
            self.fs.update_mesh_path(path.clone(), Some(status)).await?;
            let connection = self
                .fs
                .connected(Service::MeshSession, path.clone(), None, Some(status))
                .await?;
            self.active.insert(
                peer,
                Session {
                    connection,
                    misses: 0,
                    path,
                    rtt,
                    loss,
                },
            );
            return Ok(());
        }
        self.fs.update_mesh_path(path, Some(status)).await
    }

    async fn reconcile(&mut self, statuses: Vec<PeerStatus>) -> io::Result<()> {
        for session in self.active.values_mut() {
            session.misses += 1;
        }
        for status in statuses {
            self.observe(&status).await?;
        }
        // A close may still be in the peer event queue. Allow a tick for
        // its authenticated reason before reporting an unexplained loss.
        self.active.retain(|_, session| session.misses < 2);
        self.fs.report_measurements(normfs_time::Stamp::now())
    }
}

impl Drop for Sessions {
    fn drop(&mut self) {
        for (_, session) in std::mem::take(&mut self.active) {
            session.connection.finish(CloseReason::ServerStopped);
        }
    }
}

pub(super) async fn watch(
    fs: Arc<NormFS>,
    handle: MeshHandle,
    access: MeshAccess,
    mut events: Option<mpsc::Receiver<PeerEvent>>,
) -> io::Result<()> {
    let mut sessions = Sessions {
        fs,
        handle,
        access,
        active: BTreeMap::new(),
    };
    let mut refresh = interval(Duration::from_secs(1));
    refresh.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        // Never await a status command while the service might be waiting
        // for space in the peer channel. Drain queued changes in order before
        // using a snapshot, including on a rapid close and reconnect.
        tokio::select! {
            biased;
            event = async {
                match &mut events {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => match event {
                Some(PeerEvent::Active(status)) => sessions.observe(&status).await?,
                // Pending and rejected handshakes do not open a session or
                // replace the connection ID and path of an existing one.
                Some(PeerEvent::WaitingAuth { .. } | PeerEvent::DuplicateDetected { .. }) => {}
                Some(PeerEvent::Closed { peer_id, peer_code }) => {
                    // A local close also retires the connection. Only an
                    // authenticated remote close contributes a peer code.
                    if let (Some(session), Some(code)) = (sessions.active.remove(&peer_id), peer_code) {
                        session.connection.peer_closed(code);
                    }
                }
                None => return Err(io::Error::new(io::ErrorKind::BrokenPipe, "mesh peer channel closed")),
            },
            statuses = async {
                refresh.tick().await;
                sessions.handle.all_statuses().await
            } => sessions.reconcile(statuses).await?,
        }
    }
}
