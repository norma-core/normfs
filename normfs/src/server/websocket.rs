//! WebSocket handler for NormFS
//!
//! This module provides WebSocket support for NormFS, allowing clients to connect
//! via WebSocket and send/receive NormFS protocol messages.

use crate::connections::{CloseReason, Connection, Service};
use log::{debug, error, warn};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::mpsc;

use super::command_processor::{CommandProcessor, ResponseSender};
use crate::{
    proto::{ClientRequest, EncodeError, Response},
    NormFS,
};

use fastwebsockets::{FragmentCollectorRead, Frame, OpCode, WebSocketError};
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;

/// How many responses may be queued for one WebSocket client.
///
/// Bounded, and bounded at the same depth as the TCP path. A queued response
/// is already encoded, so it is a copy of its payload; unbounded, a client
/// that stops reading would accumulate those copies without limit.
const RESPONSE_CHANNEL_BUFFER: usize = 10;

/// Pong and close replies the reader owes the peer.
const CONTROL_CHANNEL_BUFFER: usize = 4;

struct AbortOnDrop(tokio::task::JoinHandle<CloseReason>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A response on its way to the socket; an encoding failure travels the same
/// way, so the writer closes the connection on it.
pub type Encoded = Result<Vec<u8>, EncodeError>;

/// WebSocket implementation of ResponseSender for normfs
pub struct WebSocketResponseSender {
    client_id: String,
    response_tx: mpsc::Sender<Encoded>,
}

impl WebSocketResponseSender {
    pub fn new(client_id: String, response_tx: mpsc::Sender<Encoded>) -> Self {
        WebSocketResponseSender {
            client_id,
            response_tx,
        }
    }
}

impl ResponseSender for WebSocketResponseSender {
    fn send_response<'a>(
        &'a self,
        response: Response<'a>,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>> {
        let encoded = response.encode();
        Box::pin(async move {
            let sent = encoded.is_ok();
            self.response_tx.send(encoded).await.is_ok() && sent
        })
    }

    fn client_id(&self) -> String {
        self.client_id.clone()
    }
}

/// Handle a WebSocket connection for NormFS
///
/// Frames are read in a task of their own: `read_frame` is not cancel-safe, and
/// a `select!` that drops it mid-frame loses the header bytes it has consumed.
pub async fn handle_websocket(
    ws: fastwebsockets::WebSocket<TokioIo<Upgraded>>,
    normfs: Arc<NormFS>,
    client_id: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    handle_websocket_from(ws, normfs, client_id, None, None).await
}

/// Supply addresses from the accepted socket. A free-form client label
/// may contain arbitrary text and is never treated as an identity.
pub async fn handle_websocket_from(
    ws: fastwebsockets::WebSocket<TokioIo<Upgraded>>,
    normfs: Arc<NormFS>,
    client_id: String,
    remote: Option<SocketAddr>,
    local: Option<SocketAddr>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let connection = normfs
        .track_socket(Service::WebSocket, remote, local)
        .await?;
    handle_tracked_websocket(ws, normfs, client_id, connection).await
}

/// Continue a hosted HTTP stream on its original connection ID.
pub async fn handle_tracked_websocket(
    ws: fastwebsockets::WebSocket<TokioIo<Upgraded>>,
    normfs: Arc<NormFS>,
    client_id: String,
    connection: Connection,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    handle_tracked_websocket_with_invite(ws, normfs, client_id, connection, None).await
}

/// A host can allow a trusted Viewer to explicitly request its private Mesh
/// link. Ordinary WebSocket, TCP and Mesh sessions never disclose it.
pub async fn handle_tracked_websocket_with_invite(
    ws: fastwebsockets::WebSocket<TokioIo<Upgraded>>,
    normfs: Arc<NormFS>,
    client_id: String,
    mut connection: Connection,
    invite: Option<ncmesh::MeshAddress>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    connection.upgrade().await?;
    let (rx, mut tx) = ws.split(tokio::io::split);
    let mut rx = FragmentCollectorRead::new(rx);

    let (normfs_response_tx, mut normfs_response_rx) =
        mpsc::channel::<Encoded>(RESPONSE_CHANNEL_BUFFER);
    let (control_tx, mut control_rx) = mpsc::channel::<Frame<'static>>(CONTROL_CHANNEL_BUFFER);

    let command_processor = CommandProcessor::new(normfs.clone()).with_mesh_invite(invite);
    let response_sender = Arc::new(WebSocketResponseSender::new(
        client_id.clone(),
        normfs_response_tx,
    ));

    // Dropping this future, e.g. when the connection's task is cancelled,
    // must not leave the reader running.
    let mut reader = AbortOnDrop(tokio::spawn(async move {
        let mut send_control = |frame: Frame<'static>| {
            let control_tx = control_tx.clone();
            async move {
                control_tx
                    .send(frame)
                    .await
                    .map_err(|_| "websocket writer has stopped")
            }
        };
        loop {
            let frame = match rx.read_frame(&mut send_control).await {
                Ok(frame) => frame,
                Err(e) => {
                    debug!("WebSocket read error: {:?}", e);
                    break match e {
                        WebSocketError::ConnectionClosed | WebSocketError::UnexpectedEOF => {
                            CloseReason::EndOfStream
                        }
                        WebSocketError::IoError(err) => match err.kind() {
                            std::io::ErrorKind::UnexpectedEof => CloseReason::EndOfStream,
                            std::io::ErrorKind::TimedOut => CloseReason::TimedOut,
                            _ => CloseReason::IoError,
                        },
                        WebSocketError::SendError(_) => CloseReason::IoError,
                        _ => CloseReason::ProtocolError,
                    };
                }
            };

            match frame.opcode {
                OpCode::Binary => match ClientRequest::decode(Vec::from(frame.payload).into()) {
                    Ok(request) => {
                        debug!("Received NormFS ClientRequest");
                        command_processor
                            .handle_request(request, response_sender.clone())
                            .await;
                    }
                    Err(e) => {
                        warn!("Failed to decode ClientRequest: {:?}", e);
                    }
                },
                OpCode::Close => {
                    debug!("WebSocket close received");
                    break CloseReason::WebSocketClose;
                }
                _ => {}
            }
        }
    }));

    // The control channel closes once the reader is done and its replies are written.
    let reason = loop {
        tokio::select! {
            Some(response) = normfs_response_rx.recv() => {
                let encoded = match response {
                    Ok(encoded) => encoded,
                    Err(e) => {
                        error!("Error encoding normfs response: {}", e);
                        break CloseReason::ProtocolError;
                    }
                };
                if let Err(e) = tx.write_frame(Frame::binary(encoded.into())).await {
                    error!("Error writing normfs response: {:?}", e);
                    break CloseReason::IoError;
                }
                if normfs_response_rx.is_empty() {
                    if let Err(e) = tx.flush().await {
                        error!("Error flushing normfs response: {:?}", e);
                        break CloseReason::IoError;
                    }
                }
            }
            control = control_rx.recv() => {
                let Some(frame) = control else {
                    break (&mut reader.0).await.unwrap_or(CloseReason::Unspecified);
                };
                let close = frame.opcode == OpCode::Close;
                if let Err(e) = tx.write_frame(frame).await {
                    error!("Error writing control frame: {:?}", e);
                    break CloseReason::IoError;
                }
                if let Err(e) = tx.flush().await {
                    error!("Error flushing control frame: {:?}", e);
                    break CloseReason::IoError;
                }
                if close {
                    break CloseReason::WebSocketClose;
                }
            }
        }
    };
    connection.finish(reason);
    Ok(())
}
