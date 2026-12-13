//! Synchronous HTTP adapter. Explicit attempts only; no redirects or automatic retry.
#[cfg(test)]
mod concurrency_tests;
#[cfg(test)]
mod expiry_tests;
mod listener;
mod reaper;
mod workers;
mod ws;

use crate::{
    Bytes, Client, Exhausted, Mode, Outcome, Packet, Request, server::expiry::Rooms, wire,
};
use listener::{Incoming, Listener};
use reaper::Reaper;
use std::{
    fmt, io,
    net::{SocketAddr, ToSocketAddrs},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::http::{Method, StatusCode, Version, header};

fn json_content_type(value: &str) -> bool {
    value
        .split(';')
        .next()
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
}

/// Volatile per-room server. Inbound TLS, deadlines and public-service hardening
/// belong to a separately configured reverse proxy; the CLI binds loopback.
pub struct HttpServer {
    listener: Listener,
    reaper: Reaper,
    rooms: Arc<Rooms>,
}

/// Inactivity lifetime for each successfully requested XID, not an entire room.
pub const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(20);
/// HTTP workers. WebSocket sessions run separately on the I/O thread.
pub const DEFAULT_WORKERS: usize = 4;
impl HttpServer {
    pub fn bind(addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::bind_with_ttl(addr, DEFAULT_CACHE_TTL)
    }

    /// Configure a nonzero inactivity TTL; wire fields and the core are unchanged.
    pub fn bind_with_ttl(addr: impl ToSocketAddrs, ttl: Duration) -> io::Result<Self> {
        if ttl.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cache TTL must be nonzero",
            ));
        }
        let rooms = Arc::new(Rooms::new(ttl));
        let reaper = Reaper::start(Arc::clone(&rooms), ttl)?;
        Ok(Self {
            listener: Listener::start(addr, rooms.clone())?,
            reaper,
            rooms,
        })
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.listener.addr
    }
    pub fn room_count(&self) -> usize {
        self.rooms.len()
    }

    fn handle(&self, mut request: Incoming) {
        self.listener.runtime.block_on(async {
            let (status, body) = self.dispatch(&mut request).await;
            // On early rejection unread bytes must never become another request.
            let reuse = matches!(status, 200 | 409)
                && request.version == Version::HTTP_11 && !request.connection_token("close");
            let status = StatusCode::from_u16(status).unwrap();
            let close = if reuse { "" } else { "Connection: close\r\n" };
            let head = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\nContent-Length: {}\r\n{close}\r\n", body.len());
            if request.stream.write_all(head.as_bytes()).await.is_err() {
                return;
            }
            if request.method != Method::HEAD && request.stream.write_all(&body).await.is_err() {
                return;
            }
            if reuse {
                self.listener.reuse(request.stream);
            }
        });
    }

    async fn dispatch(&self, request: &mut Incoming) -> (u16, Vec<u8>) {
        fn error(status: u16, message: &str) -> (u16, Vec<u8>) {
            (
                status,
                serde_json::to_vec(&serde_json::json!({"error": message})).unwrap(),
            )
        }
        if !wire::is_route(&request.target) {
            return error(404, "unknown endpoint");
        }
        let query_room = match wire::query_room(&request.target) {
            Ok(room) => room,
            Err(_) => return error(400, "invalid query room"),
        };
        if request.method != Method::POST {
            return error(405, "POST required");
        }
        let headers = &request.headers;
        if !request
            .single(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(json_content_type)
        {
            return error(415, "application/json required");
        }
        if headers.contains_key(header::CONTENT_ENCODING) {
            return error(415, "content encoding not supported");
        }
        let Some(length) = request
            .single(header::CONTENT_LENGTH)
            .filter(|_| !headers.contains_key(header::TRANSFER_ENCODING))
        else {
            return error(
                411,
                "one Content-Length required; transfer encoding unsupported",
            );
        };
        if request.upgrade() {
            return error(400, "connection upgrade unsupported");
        }
        let Some(declared_length) = length
            .to_str()
            .ok()
            .filter(|v| v.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|v| v.parse::<usize>().ok())
        else {
            return error(400, "invalid Content-Length");
        };
        let query_length = request
            .target
            .split_once('?')
            .map_or(0, |(_, query)| query.len());
        if query_length > wire::REQUEST_LIMIT
            || declared_length > wire::REQUEST_LIMIT - query_length
        {
            return error(413, "request too large");
        }
        if let Some(expect) = headers.get(header::EXPECT) {
            if !expect.as_bytes().eq_ignore_ascii_case(b"100-continue") {
                return error(417, "unsupported expectation");
            }
            if request
                .stream
                .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .await
                .is_err()
            {
                return error(400, "body read failed");
            }
        }
        let mut bytes = vec![0; declared_length];
        if request.stream.read_exact(&mut bytes).await.is_err() {
            return error(400, "incomplete request body");
        }
        let input = match wire::decode_envelope(&bytes, query_room.as_deref()) {
            Ok(r) => r,
            Err(_) => return error(400, "invalid PlySwap JSON"),
        };
        // Admission/socket reads precede cache access. Registry lookup releases
        // its lock before room locking; expiry/core/refresh and time sampling
        // are atomic under that room's lock, not the whole registry's lock.
        let outcome = match self.rooms.serve_now(input.room, &input.request) {
            Ok(outcome) => outcome,
            Err(_) => return error(503, "cache unavailable"),
        };
        // No cache lock is held during serialization, response I/O or request drop.
        match outcome {
            crate::KeyedOutcome::Reject => (409, wire::REJECTION.to_vec()),
            crate::KeyedOutcome::Ok(reply) => (200, wire::encode_response(&reply, input.b64)),
        }
    }

    /// Process at most one ordinary HTTP request. WebSockets run independently.
    /// Returns false if no request arrived in the wait.
    /// This wait is not a body-read deadline.
    pub fn serve_next(&mut self, wait: Duration) -> io::Result<bool> {
        // A synchronous caller can itself be inside Tokio, which doesn't
        // allow nesting block_on. The normal worker pool already owns threads.
        if tokio::runtime::Handle::try_current().is_ok() {
            return std::thread::scope(|scope| {
                std::thread::Builder::new()
                    .spawn_scoped(scope, || self.serve_one(wait))?
                    .join()
                    .map_err(|_| io::Error::other("HTTP worker panicked"))?
            });
        }
        self.serve_one(wait)
    }
    fn serve_one(&self, wait: Duration) -> io::Result<bool> {
        self.reaper.check()?;
        let request = self.listener.recv_timeout(wait)?;
        self.reaper.check()?;
        if let Some(request) = request {
            self.handle(request);
            Ok(true)
        } else {
            Ok(false)
        }
    }
    /// Run a fixed HTTP worker pool. Upgraded sockets do not use these workers.
    pub fn run(&mut self) -> io::Result<()> {
        self.run_until(DEFAULT_WORKERS, &AtomicBool::new(false))
    }
    /// Cooperative stop: finish worker-owned requests, then join all workers.
    /// Idle workers poll within 100ms. This does NOT cancel active socket I/O,
    /// drain the listener queue, or impose a shutdown deadline. A request
    /// racing with stop and already received is also finished. Scoped workers
    /// cannot outlive this call/server; stalled I/O can postpone return.
    pub fn run_until(&mut self, worker_count: usize, stop: &AtomicBool) -> io::Result<()> {
        workers::run(worker_count, stop, || {
            self.serve_one(Duration::from_millis(100)).map(|_| ())
        })
    }
}

#[derive(Debug)]
pub enum TransportError {
    Configuration(String),
    InvalidRequest(String),
    RequestTooLarge,
    Network(ureq::Error),
    Status(u16),
    InvalidResponse(String),
}
impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configuration(e) => write!(f, "invalid HTTP configuration: {e}"),
            Self::InvalidRequest(e) => write!(f, "not sent: invalid PlySwap request: {e}"),
            Self::RequestTooLarge => write!(
                f,
                "not sent: JSON request exceeds {} bytes; retained batch is not split",
                wire::REQUEST_LIMIT
            ),
            Self::Network(e) => write!(f, "HTTP exchange failed; delivery may have occurred: {e}"),
            Self::Status(s) => write!(f, "unexpected HTTP {s}; delivery is uncertain"),
            Self::InvalidResponse(e) => {
                write!(f, "invalid PlySwap response; delivery is uncertain: {e}")
            }
        }
    }
}
impl std::error::Error for TransportError {}

/// Fixed endpoint and room, finite overall deadline, verified TLS on HTTPS. Environment
/// proxies and redirects are disabled so they cannot silently move channel state.
pub struct HttpTransport {
    url: String,
    room: Bytes,
    agent: ureq::Agent,
}
impl HttpTransport {
    pub fn new(url: &str, room: Bytes, timeout: Duration) -> Result<Self, TransportError> {
        let uri: ureq::http::Uri = url
            .parse()
            .map_err(|e| TransportError::Configuration(format!("{e}")))?;
        if !matches!(uri.scheme_str(), Some("http" | "https"))
            || uri
                .authority()
                .is_none_or(|authority| authority.as_str().contains('@'))
            || url.contains('#')
            || uri.query().is_some()
            || timeout.is_zero()
            || room.is_empty()
        {
            return Err(TransportError::Configuration(
                "absolute HTTP(S) endpoint, nonempty room and nonzero timeout required".into(),
            ));
        }
        if wire::encode_envelope(
            &Request {
                self_xid: vec![0],
                ..Request::default()
            },
            &room,
        )
        .len()
            > wire::REQUEST_LIMIT
        {
            return Err(TransportError::Configuration(
                "room exceeds request envelope limit".into(),
            ));
        }
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .max_idle_connections(0)
            .max_idle_connections_per_host(0)
            .proxy(None)
            .timeout_global(Some(timeout))
            .build();
        Ok(Self {
            url: url.into(),
            room,
            agent: config.into(),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.url
    }

    pub fn exchange(&self, request: &Request) -> Result<Outcome, TransportError> {
        if request.self_xid.is_empty() {
            return Err(TransportError::InvalidRequest(
                "self_xid must not be empty".into(),
            ));
        }
        let body = wire::encode_envelope(request, &self.room);
        if body.len() > wire::REQUEST_LIMIT {
            return Err(TransportError::RequestTooLarge);
        }
        let mut response = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Cache-Control", "no-store")
            .send(body.as_slice())
            .map_err(TransportError::Network)?;
        let status = response.status().as_u16();
        if status != 200 && status != 409 {
            return Err(TransportError::Status(status));
        }
        if !response
            .headers()
            .get("Content-Type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(json_content_type)
            || response.headers().contains_key("Content-Encoding")
        {
            return Err(TransportError::InvalidResponse(
                "content type or encoding".into(),
            ));
        }
        let body = response
            .body_mut()
            .with_config()
            .limit(wire::RESPONSE_LIMIT as u64)
            .read_to_vec()
            .map_err(TransportError::Network)?;
        if status == 409 {
            return if body == wire::REJECTION {
                Ok(Outcome::Reject)
            } else {
                Err(TransportError::InvalidResponse(
                    "not a protocol rejection".into(),
                ))
            };
        }
        let response = wire::decode_response(&body)
            .map_err(|e| TransportError::InvalidResponse(e.to_string()))?;
        if response.room != self.room {
            return Err(TransportError::InvalidResponse(
                "reply room mismatch".into(),
            ));
        }
        let reply = response.reply;
        if reply.self_xid != request.self_xid {
            return Err(TransportError::InvalidResponse("reply XID mismatch".into()));
        }
        Ok(Outcome::Ok(reply))
    }
}

#[derive(Debug)]
pub enum ExchangeError {
    Exhausted(Exhausted),
    Transport(TransportError),
}
impl fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exhausted(e) => e.fmt(f),
            Self::Transport(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for ExchangeError {}

/// Retained client pinned to one endpoint/room. No state-changing channel setter,
/// mutable core escape hatch, automatic retry, or background scheduler.
pub struct HttpClient {
    core: Client,
    transport: HttpTransport,
}
impl HttpClient {
    pub fn new(
        namespace: Bytes,
        endpoint: &str,
        room: Bytes,
        timeout: Duration,
    ) -> Result<Self, TransportError> {
        Ok(Self {
            core: Client::new(namespace),
            transport: HttpTransport::new(endpoint, room, timeout)?,
        })
    }
    pub fn core(&self) -> &Client {
        &self.core
    }
    pub fn enqueue(&mut self, value: Bytes) {
        self.core.enqueue(value);
    }

    /// Exactly one caller-requested attempt. None is a disabled send, not a queued
    /// future action. All errors retain input; uncertain failures are not Reject.
    pub fn step(&mut self, mode: Mode) -> Result<Option<Outcome>, ExchangeError> {
        Ok(self.attempt(mode)?.map(|(_, outcome)| outcome))
    }

    /// Drain delivered values without retaining a growing receive history.
    /// Check the generation separately to distinguish completed EMPTY from idle.
    pub fn take_received(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.core.received)
    }

    pub(crate) fn attempt(
        &mut self,
        mode: Mode,
    ) -> Result<Option<(Packet, Outcome)>, ExchangeError> {
        let Some(packet) = self.core.send(mode).map_err(ExchangeError::Exhausted)? else {
            return Ok(None);
        };
        match self.transport.exchange(&packet.request) {
            Ok(outcome) => {
                self.core
                    .accept(&packet, &outcome)
                    .map_err(ExchangeError::Exhausted)?;
                Ok(Some((packet, outcome)))
            }
            Err(error) => {
                self.core.timeout();
                Err(ExchangeError::Transport(error))
            }
        }
    }
}
