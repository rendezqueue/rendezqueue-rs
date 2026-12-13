//! Retained single-room PlySwap session. Socket identity, framing and deadlines
//! belong to the transport.
use crate::client::Observed;
use crate::{Bytes, Client, Exhausted, Reply, Request};
use std::fmt;

#[derive(Debug, Default, Eq, PartialEq)]
pub struct WsUpdate {
    /// Publish in order without waiting for replies. At most previous and current.
    pub send: Vec<Request>,
    /// Exactly one completion for this local generation, including completed EMPTY.
    pub delivery: Option<Vec<Bytes>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WsError {
    UnexpectedFrame,
    NotConnected,
    AlreadyConnected,
    CounterExhausted,
}

impl fmt::Display for WsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnexpectedFrame => "unexpected PlySwap WebSocket frame",
            Self::NotConnected => "WebSocket is not connected",
            Self::AlreadyConnected => "WebSocket is already connected",
            Self::CounterExhausted => "PlySwap identity or attempt counter exhausted",
        })
    }
}
impl std::error::Error for WsError {}
impl From<Exhausted> for WsError {
    fn from(_: Exhausted) -> Self {
        Self::CounterExhausted
    }
}

pub struct WsSession {
    pub(crate) client: Client,
    connected: bool,
}

impl WsSession {
    /// Use a fresh namespace, distinct from all other retained or lost clients.
    pub fn new(namespace: Bytes) -> Self {
        Self {
            client: Client::new(namespace),
            connected: false,
        }
    }

    pub fn generation(&self) -> u64 {
        self.client.generation()
    }

    fn publish(&mut self, replay: bool) -> Result<WsUpdate, WsError> {
        let mut update = WsUpdate::default();
        if replay {
            update.send.extend(self.client.previous().cloned());
        }
        update.send.push(self.client.prepare_current()?);
        Ok(update)
    }

    pub fn start(&mut self) -> Result<WsUpdate, WsError> {
        if self.connected {
            return Err(WsError::AlreadyConnected);
        }
        let update = self.publish(true)?;
        self.connected = true;
        Ok(update)
    }

    pub fn disconnect(&mut self) {
        self.connected = false;
    }

    pub fn enqueue(&mut self, value: Bytes) -> Result<WsUpdate, WsError> {
        self.client.enqueue(value);
        if self.connected && self.client.can_publish() {
            self.publish(false)
        } else {
            Ok(WsUpdate::default())
        }
    }

    /// Immediate responses and pushed observations have the same meaning.
    /// The caller checks room and socket identity before forwarding a frame.
    pub fn receive(&mut self, reply: Reply) -> Result<WsUpdate, WsError> {
        if !self.connected {
            return Err(WsError::NotConnected);
        }
        if !reply.is_valid() {
            return Err(WsError::UnexpectedFrame);
        }
        if reply.peer_xid.is_empty() && reply.next_xid.is_empty() {
            return Ok(WsUpdate::default());
        }
        self.client.check_ws_followup()?;
        let Some(observed) = self.client.observe(&reply)? else {
            return Ok(WsUpdate::default());
        };
        let complete = observed == Observed::Complete;
        // DATA already carried our successor. Provisional EMPTY still needs sealing.
        let seal = complete && self.client.previous().is_some_and(|p| p.values.is_empty());
        let mut update = self.publish(seal)?;
        if complete {
            update.delivery = Some(reply.values);
        }
        Ok(update)
    }
}
