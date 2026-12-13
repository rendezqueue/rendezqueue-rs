# PlySwap over WebSocket

`rendezqueue serve` accepts both HTTP POSTs and WebSocket upgrades on `127.0.0.1:15050/` by default. `HttpServer::bind` always enables both transports on the same address, path and cache. The former `--ws` flag and `HttpServer::attach_websocket` method are removed. Use `server.local_addr()` for both URLs. The Rust server speaks plain HTTP/WS; a reverse proxy can terminate TLS and forward both to the same upstream.

A connection serves one room. Send text JSON with a room in the body, using the same byte encoding and limits as [HTTP](HTTP.md). Each accepted publication gets one ordinary reply. A bare `{room,self}` (plus encoding flags if needed) means there's nothing ready yet; the server then watches for a later update. A ready `peer` or `next` arrives directly, with no preliminary ACK. Replies and pushes use the publication's encoding.

A successful HTTP or WS publication checks the room's opening watchers and watchers targeting the publisher. Registration, replacement and checking the cache happen under the same room lock. Reading a watch doesn't re-publish it or refresh either row. A one-shot channel carries at most one observation per watch; only its socket task writes frames. An observation queued before a replacement comes before the response to the replacement. A stopped reader cannot hold a cache lock while the server writes to it.

## Client

`websocket::WsClient::new(namespace, endpoint, room)` pins a fresh namespace to one endpoint and room. `ws://` and certificate-verified `wss://` are supported. It sends FULL snapshots only. A reply describes a generation, not a particular send. A push crossing a local FULL can complete that generation immediately. The client retains its own FULL even if the server never received it. A distinct socket is used on reconnect: the adapter drops the old stream before it starts reading the new one.

- `enqueue` queues a byte string; `connect().await` opens a socket and publishes the previous FULL (if any) followed by current, without waiting for an intervening reply.
- `step().await` drives writes and processes one incoming frame. `Ok(None)` is not a completion. `Ok(Some(vec![]))` is a completed EMPTY; a batch containing a zero-length byte string is DATA. A delivery is returned before the next fallible socket write. Keep calling `step` after a delivery to serve the other peer.
- Call `disconnect` to drop the socket and its observation buffer, not the retained snapshots. After an error, reconnect explicitly using the **same** client. A canceled in-flight write is ambiguous; don't infer that the server didn't see it. An oversized frozen batch is not split automatically. No persistence, automatic retry or application-side effect deduplication is provided.

If driving `WsSession` without `WsClient`, validate room and socket identity before `receive`. Write each request in the `WsUpdate::send` vector in order. An idle completion seals the previous EMPTY before publishing current. Process deliveries before attempting fallible writes. On interruption, disconnect and restart the same retained session. Retrying only current can leave the peer waiting for a lost previous publication.

Try `cargo run --example ws_exchange -- ws://127.0.0.1:15050/ my-room fresh-A hello` and a second copy with `fresh-B world`. This one-batch example exits when it receives DATA; it is not an always-available recovery participant.

## Timing and scope

The server sends native Ping at half the TTL (clamped to 1 ms–10 minutes). A solicited empty Pong refreshes only the last two distinct admitted IDs, and only if **both are still live**. At the next unanswered Ping check it drops the socket. The [managed client](../README.md#one-client-either-transport) drives the stream in the background; callers using `WsClient` must keep stepping it themselves to process Ping. It enforces handshake and write deadlines (10 s); it has no extra idle application timer. A nominal Ping interval is not a bound on actual Pong processing time.

The listener admits at most 256 simultaneous WebSocket upgrades and sessions, counted after the HTTP headers have been read. After upgrading, send the first publication within 10 seconds; Pong alone does not reserve a slot. Frame sizes and write times are bounded, but this is not a public-service quota or a real-time guarantee. Ordered nonduplicating socket frames, distinct nonreused peer namespaces, correctly routed rooms, and a driver that keeps running are essential. Arbitrary repeated disconnects, expired rows, application crashes and finite counter exhaustion do not guarantee delivery. See the companion `rendezqueue-lean` repository for the exact extracted-Rust theorems and their assumptions; the Tokio/Tungstenite adapter, codecs, clocks and OS are outside those theorems.
