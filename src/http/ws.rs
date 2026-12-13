use crate::{
    Bytes, KeyedReply, Outcome, Reply,
    server::expiry::{Rooms, watches::Watch},
    wire,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    io,
    net::{SocketAddr, TcpListener, ToSocketAddrs},
    sync::Arc,
    thread,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::oneshot,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
        protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
    },
};

type Socket = WebSocketStream<TcpStream>;
const MAX_CONNECTIONS: usize = 256;
const IO_LIMIT: Duration = Duration::from_secs(10);

pub(super) struct Listener {
    stop: Option<oneshot::Sender<()>>,
    owner: Option<thread::JoinHandle<io::Result<()>>>,
}
impl Listener {
    pub(super) fn start(
        addr: impl ToSocketAddrs,
        rooms: Arc<Rooms>,
    ) -> io::Result<(SocketAddr, Self)> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (stop, shutdown) = oneshot::channel();
        let listener = {
            let _entered = rt.enter();
            tokio::net::TcpListener::from_std(listener)?
        };
        let owner = thread::Builder::new()
            .name("plyswap-ws".into())
            .spawn(move || rt.block_on(serve(listener, rooms, shutdown)))?;
        Ok((
            addr,
            Self {
                stop: Some(stop),
                owner: Some(owner),
            },
        ))
    }
    pub(super) fn check(&self) -> io::Result<()> {
        if self.owner.as_ref().is_some_and(|t| t.is_finished()) {
            Err(io::Error::other("WebSocket listener stopped"))
        } else {
            Ok(())
        }
    }
}
impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(owner) = self.owner.take() {
            let _ = owner.join();
        }
    }
}

async fn serve(
    listener: tokio::net::TcpListener,
    rooms: Arc<Rooms>,
    mut shutdown: oneshot::Receiver<()>,
) -> io::Result<()> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            _ = clients.join_next(), if !clients.is_empty() => (),
            stream = listener.accept() => {
                let stream = match stream {
                    Ok((stream, _)) => stream,
                    Err(e) if matches!(e.kind(), io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted) => continue,
                    Err(e) => {
                        // Resource pressure on accept must not tear down established sessions.
                        eprintln!("WebSocket accept failed: {e}");
                        sleep(Duration::from_millis(250)).await;
                        continue;
                    }
                };
                if clients.len() < MAX_CONNECTIONS {
                    clients.spawn(connection(stream, rooms.clone()));
                }
            }
        }
    }
}

async fn send(ws: &mut Socket, frame: Message) -> io::Result<()> {
    timeout(IO_LIMIT, ws.send(frame))
        .await?
        .map_err(io::Error::other)
}
async fn send_reply(ws: &mut Socket, room: &[u8], b64: u8, reply: Reply) -> io::Result<()> {
    let body = wire::encode_response(
        &KeyedReply {
            room: room.to_vec(),
            reply,
        },
        b64,
    );
    send(
        ws,
        Message::Text(String::from_utf8(body).expect("serialized JSON").into()),
    )
    .await
}

#[allow(clippy::result_large_err)] // tungstenite's handshake callback signature
async fn connection(stream: TcpStream, rooms: Arc<Rooms>) -> io::Result<()> {
    let config = WebSocketConfig::default()
        .read_buffer_size(8192)
        .max_frame_size(Some(wire::REQUEST_LIMIT))
        .max_message_size(Some(wire::REQUEST_LIMIT));
    let mut ws = timeout(
        IO_LIMIT,
        accept_hdr_async_with_config(
            stream,
            |req: &Request, response: Response| {
                if req.uri().path_and_query().map(|x| x.as_str()) == Some(wire::ROUTE) {
                    Ok(response)
                } else {
                    Err(Response::builder().status(404).body(None).unwrap())
                }
            },
            Some(config),
        ),
    )
    .await?
    .map_err(io::Error::other)?;
    let first_publication = Instant::now() + IO_LIMIT;
    let interval = rooms.ping_interval();
    let mut ping = interval_at(Instant::now() + interval, interval);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut awaiting = false;
    let mut watch: Option<Watch> = None;
    let mut ids: Vec<Bytes> = Vec::new();
    let mut room = Bytes::new();
    let mut flags = 0;
    let reason = loop {
        let frame = tokio::select! {
            _ = sleep_until(first_publication), if room.is_empty() => break CloseCode::Policy,
            _ = ping.tick() => {
                if awaiting {
                    return Ok(());
                }
                send(&mut ws, Message::Ping(Default::default())).await?;
                awaiting = true;
                continue;
            }
            reply = async { (&mut watch.as_mut().unwrap().rx).await }, if watch.is_some() => {
                watch.take();
                send_reply(&mut ws, &room, flags, reply.map_err(io::Error::other)?).await?;
                continue;
            }
            frame = ws.next() => frame.transpose().map_err(io::Error::other)?,
        };

        let text = match frame {
            Some(Message::Text(text)) => text,
            Some(Message::Pong(bytes)) => {
                if awaiting && bytes.is_empty() {
                    if !room.is_empty() && !rooms.refresh(&room, &ids)? {
                        return Ok(());
                    }
                    awaiting = false;
                }
                continue;
            }
            Some(Message::Ping(_)) => {
                timeout(IO_LIMIT, ws.flush())
                    .await?
                    .map_err(io::Error::other)?;
                continue;
            }
            Some(Message::Close(_)) => {
                let _ = timeout(IO_LIMIT, ws.flush()).await;
                return Ok(());
            }
            None => return Ok(()),
            _ => break CloseCode::Unsupported,
        };
        let Ok(input) = wire::decode_envelope(text.as_bytes(), None) else {
            break CloseCode::Invalid;
        };
        if !room.is_empty() && room != input.room {
            break CloseCode::Policy;
        }

        // Drain the old watch with its own encoding before receipting its replacement.
        let admission = rooms.subscribe(&input.room, &input.request, watch.as_mut())?;
        watch = admission.watch;
        if let Some(prior) = admission.crossed {
            send_reply(&mut ws, &room, flags, prior).await?;
        }
        let Outcome::Ok(reply) = admission.outcome else {
            break CloseCode::Policy;
        };
        room = input.room;
        flags = input.b64;
        let self_xid = input.request.self_xid;
        ids.retain(|id| *id != self_xid);
        ids.insert(0, self_xid.clone());
        ids.truncate(2);

        let receipt = Reply {
            self_xid,
            ..Reply::default()
        };
        send_reply(&mut ws, &room, flags, receipt).await?;
        if watch.is_none() {
            send_reply(&mut ws, &room, flags, reply).await?;
        }
    };
    let _ = timeout(
        IO_LIMIT,
        ws.close(Some(CloseFrame {
            code: reason,
            reason: Default::default(),
        })),
    )
    .await;
    Ok(())
}
