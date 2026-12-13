//! Retained single-room PlySwap session. Socket identity, room routing, framing,
//! deadlines and receipt uncertainty belong to the transport, not this state.
use crate::client::Observed;
use crate::ws_channel::{Channel, Frame};
use crate::{Bytes, Client, Exhausted, Mode, Reply, Request};
use std::fmt;

#[derive(Debug, Default, Eq, PartialEq)]
pub struct WsUpdate {
    pub send: Option<Request>,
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
    channel: Option<Channel>,
}

impl WsSession {
    /// Use a fresh namespace, distinct from all other retained or lost clients.
    pub fn new(namespace: Bytes) -> Self {
        Self {
            client: Client::new(namespace),
            channel: None,
        }
    }

    pub fn generation(&self) -> u64 {
        self.client.generation()
    }

    pub fn awaiting_receipt(&self) -> bool {
        self.client.active().is_some()
    }

    fn issue(&mut self, mode: Mode) -> Result<WsUpdate, WsError> {
        Ok(WsUpdate {
            send: self.client.issue(mode, false)?.map(|p| p.request),
            delivery: None,
        })
    }

    pub fn start(&mut self) -> Result<WsUpdate, WsError> {
        if self.channel.is_some() {
            return Err(WsError::AlreadyConnected);
        }
        self.channel = Some(Channel::default());
        self.issue(if self.client.previous().is_some() {
            Mode::Previous
        } else {
            Mode::Current
        })
    }

    pub fn disconnect(&mut self) {
        self.channel = None;
        self.client.timeout();
    }

    pub fn enqueue(&mut self, value: Bytes) -> Result<WsUpdate, WsError> {
        self.client.enqueue(value);
        self.wake()
    }

    fn wake(&mut self) -> Result<WsUpdate, WsError> {
        if self
            .channel
            .as_ref()
            .is_some_and(|ch| ch.watching.is_some())
            && self.client.can_publish()
            && !self.awaiting_receipt()
        {
            self.issue(Mode::Current)
        } else {
            Ok(WsUpdate::default())
        }
    }

    /// Accept a room-validated reply from the current socket only. A receipt can
    /// release an earlier crossed observation, but supplies no peer data itself.
    pub fn receive(&mut self, reply: Reply) -> Result<WsUpdate, WsError> {
        let frame = self.channel.as_mut().ok_or(WsError::NotConnected)?.receive(
            self.client.active().map(|p| &p.request),
            &self.client.self_id(),
            reply,
        );
        let push = match frame {
            Frame::Unexpected => return Err(WsError::UnexpectedFrame),
            Frame::Ignore => return Ok(WsUpdate::default()),
            Frame::PreviousReceipt => {
                self.client.timeout();
                return self.issue(Mode::Current);
            }
            Frame::CurrentReceipt(crossed) => {
                self.client.timeout();
                let Some(push) = crossed else {
                    return self.wake();
                };
                push
            }
            Frame::Observe(push) => push,
        };
        self.client.check_ws_followup()?;
        let channel = self.channel.as_mut().expect("connected");
        let watch = channel.watching.as_ref().expect("observation has a watch");
        let Some(observed) = self.client.observe(watch, &push)? else {
            return self.wake();
        };
        // If our admitted row was idle, we owe a sealed EMPTY previous FULL before
        // publishing current. Nonempty rows already supplied their own successor.
        let seal = observed == Observed::Complete && watch.next_xid.is_empty();
        channel.watching = None;
        let mut update = self.issue(if seal { Mode::Previous } else { Mode::Current })?;
        if observed == Observed::Complete {
            update.delivery = Some(push.values);
        }
        Ok(update)
    }
}
