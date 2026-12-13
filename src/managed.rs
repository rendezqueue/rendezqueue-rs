use crate::{
    Bytes, Mode, Outcome,
    http::{ExchangeError, HttpClient, TransportError},
    websocket::WsClient,
};
use std::{io, time::Duration};
use tokio::{
    runtime::Handle,
    sync::mpsc,
    task::{JoinHandle, spawn_blocking},
    time::sleep,
};

const CAPACITY: usize = 16;

/// One live room, driven on the current Tokio runtime. Each instance gets a
/// fresh identity, even when the human-readable hue is reused.
///
/// Discovery starts immediately. The driver keeps working between calls to
/// [`Self::recv`], but a full output queue stalls progress. Each queue holds
/// 16 entries. Set a deadline if the peer might never arrive.
///
/// Dropping the client stops the driver, not necessarily an in-flight POST.
/// Use [`Self::close`] to wait for it. Neither operation flushes queued data.
pub struct RendezqueueClient {
    input: mpsc::Sender<Bytes>,
    output: mpsc::Receiver<Vec<Bytes>>,
    driver: Option<JoinHandle<io::Result<()>>>,
}

impl RendezqueueClient {
    /// Start discovery at an absolute HTTP(S) or WS(S) endpoint. Requires a
    /// running Tokio runtime with I/O and time enabled. Idle HTTP polling and
    /// retries default to 2 s. A lost socket reconnects and replays retained data.
    pub fn new(url: &str, room: impl AsRef<[u8]>, hue: &str) -> io::Result<Self> {
        Self::with_poll_interval(url, room, hue, Duration::from_secs(2))
    }

    /// Set the idle HTTP poll interval and delay between transport retries.
    /// Healthy WebSocket traffic never waits for this timer.
    pub fn with_poll_interval(
        url: &str,
        room: impl AsRef<[u8]>,
        hue: &str,
        interval: Duration,
    ) -> io::Result<Self> {
        let runtime = Handle::try_current().map_err(io::Error::other)?;
        if interval.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero poll interval",
            ));
        }
        let mut namespace = hue.as_bytes().to_vec();
        namespace.push(b'-');
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|e| io::Error::other(e.to_string()))?;
        namespace.extend(nonce);
        let room = room.as_ref().to_vec();
        let (input, incoming) = mpsc::channel(CAPACITY);
        let (outgoing, output) = mpsc::channel(CAPACITY);
        let driver = if url.starts_with("ws://") || url.starts_with("wss://") {
            let ws = WsClient::new(namespace, url, room)?;
            runtime.spawn(async move {
                tokio::select! {
                    _ = outgoing.closed() => Ok(()),
                    result = socket(ws, incoming, &outgoing, interval) => result,
                }
            })
        } else {
            let http = HttpClient::new(namespace, url, room, Duration::from_secs(10))
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            runtime.spawn(poll(http, incoming, outgoing, interval))
        };
        Ok(Self {
            input,
            output,
            driver: Some(driver),
        })
    }

    /// Queue one DATA element (possibly zero bytes), not a delivery receipt.
    /// Full and Closed errors return ownership of the unsent value.
    /// The encoded request must fit 1 MiB. Oversize errors surface on [`Self::recv`].
    pub fn send(&self, value: Bytes) -> Result<(), mpsc::error::TrySendError<Bytes>> {
        self.input.try_send(value)
    }

    /// Receive one completed generation. `[]` is EMPTY; `[[]]` is DATA.
    /// Canceling this wait leaves the next completion available. Transient
    /// network losses retry internally; an error here is terminal.
    pub async fn recv(&mut self) -> io::Result<Vec<Bytes>> {
        if let Some(values) = self.output.recv().await {
            return Ok(values);
        }
        self.join().await?;
        Err(io::ErrorKind::BrokenPipe.into())
    }

    /// Stop and wait for owned I/O, discarding pending input and output.
    /// This is not confirmation of delivery or a resumable handoff.
    pub async fn close(mut self) -> io::Result<()> {
        self.output.close();
        self.join().await
    }

    async fn join(&mut self) -> io::Result<()> {
        let Some(driver) = &mut self.driver else {
            return Ok(());
        };
        let result = driver.await;
        self.driver = None;
        result.map_err(io::Error::other)?
    }
}

// TLS certificate failures also arrive as I/O errors. Don't quietly retry
// invalid data, invalid parameters or permission failures forever.
fn retry_io(error: &io::Error) -> bool {
    !matches!(
        error.kind(),
        io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput | io::ErrorKind::PermissionDenied
    )
}

fn retry_socket(error: &io::Error) -> bool {
    use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
    match error.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
        Some(Error::Http(response)) => matches!(response.status().as_u16(), 408 | 429 | 500..=599),
        Some(Error::Io(e)) => retry_io(e),
        Some(
            Error::ConnectionClosed
            | Error::AlreadyClosed
            | Error::Protocol(
                ProtocolError::ResetWithoutClosingHandshake | ProtocolError::HandshakeIncomplete,
            ),
        ) => true,
        _ => matches!(
            error.kind(),
            io::ErrorKind::NotConnected | io::ErrorKind::TimedOut
        ),
    }
}

fn retry_http(error: &TransportError) -> bool {
    use ureq::Error;
    match error {
        TransportError::Network(Error::Io(e)) => retry_io(e),
        TransportError::Network(
            Error::Timeout(_)
            | Error::HostNotFound
            | Error::ConnectionFailed
            | Error::Protocol(_)
            | Error::BodyStalled,
        )
        | TransportError::Status(408 | 429 | 500..=599) => true,
        _ => false,
    }
}

async fn socket(
    mut client: WsClient,
    mut input: mpsc::Receiver<Bytes>,
    output: &mpsc::Sender<Vec<Bytes>>,
    interval: Duration,
) -> io::Result<()> {
    loop {
        let session = async {
            client.connect().await?;
            loop {
                if let Some(values) = client.step_with_input(Some(&mut input)).await? {
                    if output.send(values).await.is_err() {
                        return Ok(());
                    }
                }
            }
        };
        match session.await {
            Err(error) if retry_socket(&error) => (),
            result => return result,
        }
        sleep(interval).await;
    }
}

/// Alternate snapshots on idle polls. Newly publishable input can interrupt
/// this wait, but never error backoff or a required repair.
async fn idle(
    client: &mut HttpClient,
    input: &mut mpsc::Receiver<Bytes>,
    output: &mpsc::Sender<Vec<Bytes>>,
    interval: Duration,
    last: Mode,
) -> Option<Mode> {
    let wait = sleep(interval);
    tokio::pin!(wait);
    while !client.core().can_publish() {
        tokio::select! {
            _ = output.closed() => return None,
            _ = &mut wait => {
                return Some(if last == Mode::Current && client.core().previous().is_some() {
                    Mode::Previous
                } else {
                    Mode::Current
                });
            }
            value = input.recv(), if client.core().queued().is_empty() => client.enqueue(value?),
        }
    }
    Some(Mode::Current)
}

async fn poll(
    mut client: HttpClient,
    mut input: mpsc::Receiver<Bytes>,
    output: mpsc::Sender<Vec<Bytes>>,
    interval: Duration,
) -> io::Result<()> {
    let mut mode = Mode::Current;
    let mut sealing = false;
    while !output.is_closed() {
        // Admit at most one queued tail behind the frozen batch. Never drain
        // the bounded channel into unbounded retained storage.
        if client.core().queued().is_empty() {
            if let Ok(value) = input.try_recv() {
                client.enqueue(value);
            }
        }
        let generation = client.core().generation();
        let discovering = client.core().peer_xid.is_empty();
        let result;
        (client, result) = spawn_blocking(move || {
            let result = client.attempt(mode);
            (client, result)
        })
        .await
        .map_err(io::Error::other)?;
        let (packet, outcome) = match result {
            Ok(Some(pair)) => pair,
            Ok(None) => unreachable!("driver schedules only enabled requests"),
            Err(ExchangeError::Transport(error)) if retry_http(&error) => {
                tokio::select! {
                    _ = output.closed() => return Ok(()),
                    _ = sleep(interval) => continue,
                }
            }
            Err(error) => return Err(io::Error::other(error)),
        };
        let request = packet.request;
        match outcome {
            // A rejected reference has cleared its hint. Repair the same slot now.
            Outcome::Reject if request.is_reference() => continue,
            Outcome::Reject => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PlySwap FULL rejected",
                ));
            }
            Outcome::Ok(_) if generation != client.core().generation() => {
                if output.send(client.take_received()).await.is_err() {
                    return Ok(());
                }
                sealing = request.next_xid.is_empty();
                mode = if sealing {
                    Mode::Previous
                } else {
                    Mode::Current
                };
                continue;
            }
            Outcome::Ok(_) if sealing || (discovering && !client.core().peer_xid.is_empty()) => {
                sealing = false;
                mode = Mode::Current;
                continue;
            }
            Outcome::Ok(_) => (),
        }
        let Some(next) = idle(&mut client, &mut input, &output, interval, mode).await else {
            break;
        };
        mode = next;
    }
    Ok(())
}
