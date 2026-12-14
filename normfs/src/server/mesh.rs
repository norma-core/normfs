//! Serve the NormFS binary protocol on a shared ncmesh endpoint.

use super::{frame, CommandProcessor, ResponseSender};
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
pub use endpoint::{MeshConfig, MeshEndpoint};
pub use relay::MeshRelay;

/// Queue access for authenticated peers, independent of the endpoint's saved peers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeshAccess {
    All,
    /// An empty list denies access to all peers.
    Only(Vec<NodeId>),
}

/// A listener on PORT_NORMFS. The caller retains the mux and its other services.
pub struct MeshServer {
    listener: MeshStreamListener,
    local_id: NodeId,
    normfs: Arc<NormFS>,
    access: MeshAccess,
}

impl MeshServer {
    pub async fn new(
        mux: &MeshStreamMux,
        normfs: Arc<NormFS>,
        access: MeshAccess,
    ) -> io::Result<Self> {
        let listener = mux.listen(PORT_NORMFS).await.map_err(io::Error::other)?;
        if access == MeshAccess::All {
            log::warn!("All authenticated mesh peers can read and write NormFS queues");
        }
        Ok(Self {
            listener,
            local_id: mux.handle().local_node_id(),
            normfs,
            access,
        })
    }

    pub async fn run(mut self) -> io::Result<()> {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    let Some((peer, stream)) = accepted else {
                        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "mesh listener closed"));
                    };
                    // The endpoint may also know saved peers or admit them for other services.
                    if matches!(&self.access, MeshAccess::Only(ids) if !ids.contains(&peer)) {
                        continue;
                    }
                    let processor = CommandProcessor::with_mesh_peer_id(self.normfs.clone(), self.local_id);
                    connections.spawn(async move {
                        if let Err(e) = serve(stream, processor).await {
                            log::debug!("NormFS mesh stream closed: {e}");
                        }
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
