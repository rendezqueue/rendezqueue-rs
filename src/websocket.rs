//! Caller-driven single-room WebSocket client. Keep driving after a delivery:
//! its next FULL (including a sealed EMPTY) may still need to go on the wire.
use crate::{Bytes, Request, WsSession, wire};
use futures_util::{SinkExt, StreamExt};
use std::{io, time::Duration};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{
        Message,
        http::Uri,
        protocol::{WebSocketConfig, frame::coding::CloseCode},
    },
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const DEADLINE: Duration = Duration::from_secs(10);

pub struct WsClient {
    session: WsSession,
    endpoint: String,
    room: Bytes,
    socket: Option<Socket>,
    outgoing: Option<Request>,
    deadline: Option<Instant>,
}
impl WsClient {
    /// Pin retained state to a fresh namespace, one room, and a full ws(s) URL.
    pub fn new(namespace: Bytes, endpoint: &str, room: Bytes) -> io::Result<Self> {
        let uri = endpoint.parse::<Uri>().map_err(io::Error::other)?;
        if !matches!(uri.scheme_str(), Some("ws" | "wss"))
            || uri.authority().is_none_or(|a| a.as_str().contains('@'))
            || endpoint.contains(['#', '?'])
            || namespace.is_empty()
            || room.is_empty()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected ws(s) URL without credentials, query or fragment; nonempty namespace and room",
            ));
        }
        Ok(Self {
            session: WsSession::new(namespace),
            endpoint: endpoint.into(),
            room,
            socket: None,
            outgoing: None,
            deadline: None,
        })
    }
    pub fn generation(&self) -> u64 {
        self.session.generation()
    }
    pub fn disconnect(&mut self) {
        self.socket = None;
        self.session.disconnect();
        self.outgoing = None;
        self.deadline = None;
    }
    /// Replace any old socket. Replay previous first, then current on its receipt.
    pub async fn connect(&mut self) -> io::Result<()> {
        self.disconnect();
        let config = WebSocketConfig::default()
            .read_buffer_size(8192)
            .max_message_size(Some(wire::RESPONSE_LIMIT))
            .max_frame_size(Some(wire::RESPONSE_LIMIT));
        let (socket, _) = timeout(
            DEADLINE,
            connect_async_with_config(self.endpoint.as_str(), Some(config), true),
        )
        .await?
        .map_err(io::Error::other)?;
        self.outgoing = self.session.start().map_err(io::Error::other)?.send;
        self.socket = Some(socket);
        let result = self.publish().await;
        if result.is_err() {
            self.disconnect();
        }
        result
    }
    /// Queue bytes locally. `step` performs any resulting socket write.
    pub fn enqueue(&mut self, value: Bytes) -> io::Result<()> {
        if self.socket.is_none() {
            self.disconnect();
        }
        let action = self.session.enqueue(value).map_err(io::Error::other)?;
        if action.send.is_some() {
            self.outgoing = action.send;
        }
        Ok(())
    }
    async fn publish(&mut self) -> io::Result<()> {
        if let Some(request) = self.outgoing.take() {
            let bytes = wire::encode_envelope(&request, &self.room);
            if bytes.len() > wire::REQUEST_LIMIT {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "retained batch exceeds request limit",
                ));
            }
            // Cancellation during a write is ambiguous. Dropping the local socket
            // fences it; reconnect regenerates FULL from the retained snapshots.
            let mut socket = self.socket.take().ok_or_else(not_connected)?;
            timeout(
                DEADLINE,
                socket.send(Message::Text(
                    String::from_utf8(bytes).expect("serialized JSON").into(),
                )),
            )
            .await?
            .map_err(io::Error::other)?;
            self.socket = Some(socket);
            self.deadline = Some(Instant::now() + DEADLINE);
        }
        Ok(())
    }
    /// One frame, no automatic reconnect. `Some([])` is a completed EMPTY, not
    /// an idle read. Return delivery before attempting a fallible next write.
    pub async fn step(&mut self) -> io::Result<Option<Vec<Bytes>>> {
        self.step_with_input(None).await
    }

    pub(crate) async fn step_with_input(
        &mut self,
        input: Option<&mut mpsc::Receiver<Bytes>>,
    ) -> io::Result<Option<Vec<Bytes>>> {
        let res = self.step_connected(input).await;
        if res.is_err() {
            self.disconnect();
        }
        res
    }
    async fn step_connected(
        &mut self,
        input: Option<&mut mpsc::Receiver<Bytes>>,
    ) -> io::Result<Option<Vec<Bytes>>> {
        self.publish().await?;
        // Only the pending read may be interrupted by application input, never
        // a write or a Pong flush. The receipt deadline stays absolute.
        let frame = if let Some(input) = input.filter(|_| self.session.client.queued().is_empty()) {
            tokio::select! {
                frame = self.read_frame() => frame?,
                value = input.recv() => {
                    self.enqueue(value.ok_or_else(not_connected)?)?;
                    return Ok(None);
                }
            }
        } else {
            self.read_frame().await?
        };
        self.process_frame(frame).await
    }

    async fn read_frame(&mut self) -> io::Result<Message> {
        let socket = self.socket.as_mut().ok_or_else(not_connected)?;
        let frame = if let Some(at) = self.deadline {
            if Instant::now() >= at {
                return Err(io::ErrorKind::TimedOut.into());
            }
            timeout_at(at, socket.next()).await?
        } else {
            socket.next().await
        };
        frame
            .transpose()
            .map_err(io::Error::other)?
            .ok_or_else(not_connected)
    }

    async fn process_frame(&mut self, frame: Message) -> io::Result<Option<Vec<Bytes>>> {
        match frame {
            Message::Ping(_) => {
                let socket = self.socket.as_mut().ok_or_else(not_connected)?;
                timeout(DEADLINE, socket.flush())
                    .await?
                    .map_err(io::Error::other)?;
                Ok(None)
            }
            Message::Pong(_) => Ok(None),
            Message::Text(text) => {
                let response = wire::decode_response(text.as_bytes()).map_err(io::Error::other)?;
                if response.room != self.room {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected PlySwap room",
                    ));
                }
                let update = self
                    .session
                    .receive(response.reply)
                    .map_err(io::Error::other)?;
                if !self.session.awaiting_receipt() || update.send.is_some() {
                    self.deadline = None;
                }
                self.outgoing = update.send;
                Ok(update.delivery)
            }
            Message::Close(Some(close))
                if matches!(
                    close.code,
                    CloseCode::Policy
                        | CloseCode::Protocol
                        | CloseCode::Unsupported
                        | CloseCode::Size
                        | CloseCode::Invalid
                ) =>
            {
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    close.to_string(),
                ))
            }
            Message::Close(_) => Err(not_connected()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "socket closed or non-text PlySwap frame; delivery uncertain",
            )),
        }
    }
}

fn not_connected() -> io::Error {
    io::ErrorKind::NotConnected.into()
}
