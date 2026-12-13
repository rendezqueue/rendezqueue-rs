use super::listener::{Incoming, Stream};
use crate::{
    Bytes, KeyedReply, Outcome, Reply,
    server::expiry::{Rooms, watches::Watch},
    wire,
};
use futures_util::{SinkExt, StreamExt};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::server::{Request, create_response, write_response},
        http::{StatusCode, header},
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

type Socket = WebSocketStream<Stream>;
pub(super) const MAX_CONNECTIONS: usize = 256;
pub(super) const IO_LIMIT: Duration = Duration::from_secs(10);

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

pub(super) async fn connection(mut incoming: Incoming, rooms: Arc<Rooms>) -> io::Result<()> {
    if incoming.headers.contains_key(header::TRANSFER_ENCODING)
        || (incoming.headers.contains_key(header::CONTENT_LENGTH)
            && !incoming
                .single(header::CONTENT_LENGTH)
                .is_some_and(|v| v == "0"))
    {
        return incoming.reject(StatusCode::BAD_REQUEST).await;
    }
    let mut req = Request::new(());
    *req.version_mut() = incoming.version;
    *req.headers_mut() = std::mem::take(&mut incoming.headers);
    let Ok(response) = create_response(&req) else {
        return incoming.reject(StatusCode::BAD_REQUEST).await;
    };
    let mut bytes = Vec::new();
    write_response(&mut bytes, &response).map_err(io::Error::other)?;
    timeout(IO_LIMIT, incoming.stream.write_all(&bytes)).await??;
    let config = WebSocketConfig::default()
        .read_buffer_size(8192)
        .max_frame_size(Some(wire::REQUEST_LIMIT))
        .max_message_size(Some(wire::REQUEST_LIMIT));
    let mut ws =
        WebSocketStream::from_raw_socket(incoming.stream, Role::Server, Some(config)).await;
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

        // Drain the old watch with its own encoding before replying to its replacement.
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
        ids.insert(0, self_xid);
        ids.truncate(2);
        send_reply(&mut ws, &room, flags, reply).await?;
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
