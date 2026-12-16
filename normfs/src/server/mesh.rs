//! Serve the NormFS binary protocol on a shared ncmesh endpoint.

use super::{frame, CommandProcessor, ResponseSender};
use crate::connections::{CloseReason, Service};
use crate::proto::{ClientRequest, Response};
use crate::NormFS;
use ncmesh::stream::{MeshStream, MeshStreamListener, MeshStreamMux, PORT_NORMFS};
pub use ncmesh::NodeId;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

mod endpoint;
mod relay;
mod sessions;
pub use endpoint::{MeshConfig, MeshEndpoint};
pub use relay::MeshRelay;

/// Queue access for authenticated peers, independent of the endpoint's saved peers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeshAccess {
    All,
    /// An empty list denies access to all peers.
    Only(Vec<NodeId>),
}

impl MeshAccess {
    pub fn allows(&self, peer: NodeId) -> bool {
        match self {
            Self::All => true,
            Self::Only(ids) => ids.contains(&peer),
        }
    }
}

/// A listener on PORT_NORMFS. The caller retains the mux and its other services.
pub struct MeshServer {
    listener: MeshStreamListener,
    handle: ncmesh::service::MeshHandle,
    events: Option<mpsc::Receiver<ncmesh::service::PeerEvent>>,
    normfs: Arc<NormFS>,
    access: MeshAccess,
}

impl Drop for MeshServer {
    fn drop(&mut self) {
        let id = self.handle.local_node_id();
        let mut listeners = self.normfs.mesh_listeners.lock().unwrap();
        if let Some(count) = listeners.get_mut(&id) {
            *count -= 1;
            if *count == 0 {
                listeners.remove(&id);
            }
        }
    }
}

impl MeshServer {
    pub async fn new(
        mux: &MeshStreamMux,
        normfs: Arc<NormFS>,
        access: MeshAccess,
    ) -> io::Result<Self> {
        let listener = mux.listen(PORT_NORMFS).await.map_err(io::Error::other)?;
        if access == MeshAccess::All {
            log::warn!(
                "All authenticated Mesh peers can read all queues and write application queues"
            );
        }
        let id = mux.handle().local_node_id();
        *normfs.mesh_listeners.lock().unwrap().entry(id).or_default() += 1;
        Ok(Self {
            listener,
            handle: mux.handle().clone(),
            events: None,
            normfs,
            access,
        })
    }

    /// Attach the independent receiver from
    /// [ncmesh::service::MeshService::start_observed]. This captures short
    /// idle sessions, their final paths and authenticated close codes even
    /// when the mux's raw message queue is full.
    pub fn with_peer_events(mut self, events: mpsc::Receiver<ncmesh::service::PeerEvent>) -> Self {
        self.events = Some(events);
        self
    }

    pub async fn run(mut self) -> io::Result<()> {
        // A stream can arrive before the first peer event finishes. Prepare
        // the writer before sampling paths, so the first sample never waits
        // for storage while a newer one is already available.
        self.normfs.start_connection_log().await?;
        let watch = sessions::watch(
            self.normfs.clone(),
            self.handle.clone(),
            self.access.clone(),
            self.events.take(),
        );
        // Continue processing peer events even while a stream waits for
        // its connection record to be appended.
        tokio::select! {
            result = watch => result,
            result = self.serve_streams() => result,
        }
    }

    async fn serve_streams(mut self) -> io::Result<()> {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let Some((peer, stream)) = accepted else {
                        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "mesh listener closed"));
                    };
                    // The endpoint may also know saved peers or admit them for other services.
                    if !self.access.allows(peer) {
                        continue;
                    }
                    let processor = CommandProcessor::with_mesh_peer_id(self.normfs.clone(), self.handle.local_node_id());
                    let connection = self.normfs.track_mesh_stream(
                        &self.handle, &stream, PORT_NORMFS, Service::NormFs,
                    ).await?;
                    connections.spawn(async move {
                        let reason = match serve(stream, processor).await {
                            Ok(()) => CloseReason::EndOfStream,
                            Err(e) => {
                                log::debug!("NormFS mesh stream closed: {e}");
                                match e.kind() {
                                    io::ErrorKind::InvalidData => CloseReason::ProtocolError,
                                    io::ErrorKind::UnexpectedEof => CloseReason::EndOfStream,
                                    io::ErrorKind::TimedOut => CloseReason::TimedOut,
                                    _ => CloseReason::IoError,
                                }
                            }
                        };
                        connection.finish(reason);
                    });
                }
                Some(result) = connections.join_next(), if !connections.is_empty() => {
                    if let Err(e) = result {
                        log::warn!("NormFS mesh stream task failed: {e}");
                    }
                }
            }
        }
    }
}

struct Sender {
    peer: NodeId,
    responses: mpsc::Sender<io::Result<Vec<u8>>>,
}

impl ResponseSender for Sender {
    fn send_response<'a>(
        &'a self,
        response: Response<'a>,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        Box::pin(async move {
            // Reserve before encoding so a slow peer bounds the number of frame copies.
            let Ok(slot) = self.responses.reserve().await else {
                return false;
            };
            let encoded = frame::encode_response(&response);
            let ok = encoded.is_ok();
            slot.send(encoded);
            ok
        })
    }

    fn client_id(&self) -> String {
        self.peer.to_string()
    }
}

async fn serve(stream: MeshStream, processor: CommandProcessor) -> io::Result<()> {
    let (responses, mut outgoing) = mpsc::channel(10);
    let sender = Arc::new(Sender {
        peer: stream.peer_id(),
        responses,
    });
    let (mut reader, mut writer) = tokio::io::split(stream);

    // Poll both loops through the entire connection. Cancelling a read for every
    // response would discard partial headers when requests are pipelined.
    let read = async {
        loop {
            let mut header = [0; frame::FRAME_HEADER_SIZE];
            reader.read_exact(&mut header).await?;
            let len = frame::decode_header(&header)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            // A header alone must never allocate up to the 5 GiB protocol limit.
            let mut payload = Vec::new();
            (&mut reader).take(len).read_to_end(&mut payload).await?;
            if payload.len() as u64 != len {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let request = ClientRequest::decode(payload.into())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            processor.handle_request(request, sender.clone()).await;
        }
    };
    let write = async {
        while let Some(frame) = outgoing.recv().await {
            writer.write_all(&frame?).await?;
        }
        Ok(())
    };
    tokio::select! {
        result = read => result,
        result = write => result,
    }
}
