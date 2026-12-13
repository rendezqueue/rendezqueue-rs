# PlySwap over WebSocket

`rendezqueue serve 127.0.0.1:15050 --ws 127.0.0.1:15051` starts HTTP and WebSocket listeners over **one cache**. Both use `/`. The second bind is optional; `HttpServer::attach_websocket` is its library equivalent. To expose one public path, a reverse proxy must route upgrades to the WS listener and ordinary POSTs to HTTP. The Rust listeners do not terminate TLS. No proxy or deployment is included.

A connection serves one room. Send text JSON with a room in the body, using the same byte encoding and limits as [HTTP](HTTP.md). Each admitted request gets a bare receipt (`room`, `self`, and encoding flags if needed). A `peer` or `next` reply is a separate observation: it can be ready immediately or pushed later. Every frame uses the encoding requested by its publication. A close never confirms admission.

A successful HTTP or WS publication checks the room's opening watchers and watchers targeting the publisher. Registration, replacement and checking the cache happen under the same room lock. Reading a watch doesn't re-publish it or refresh either row. A one-shot channel carries at most one observation per watch; only its socket task writes frames. An observation queued before a replacement comes before the replacement receipt. A stopped reader cannot hold a cache lock while the server writes to it.

## Client

`websocket::WsClient::new(namespace, endpoint, room)` pins a fresh namespace to one endpoint and room. `ws://` and certificate-verified `wss://` are supported. It sends FULL snapshots only. There are no wire request numbers. There is one unreceipted send and one crossed-observation slot for a room. A distinct socket is used on reconnect: the adapter drops the old stream before it starts reading the new one.

- `enqueue` queues a byte string; `connect().await` opens a socket and sends the first publication. After a disconnect it restores the previous generation first when one exists.
- `step().await` drives writes and processes one incoming frame. `Ok(None)` is not a completion. `Ok(Some(vec![]))` is a completed EMPTY; a batch containing a zero-length byte string is DATA. A delivery is returned before the next fallible socket write. Keep calling `step` after a delivery to serve the other peer.
- Call `disconnect` to drop the socket and its observation buffer, not the retained snapshots. After an error, reconnect explicitly using the **same** client. A canceled in-flight write is ambiguous; don't infer that the server didn't see it. An oversized frozen batch is not split automatically. No persistence, automatic retry or application-side effect deduplication is provided.

If driving `WsSession` without `WsClient`, validate room and socket identity before `receive`, deliver frames in FIFO order without duplication, and publish each `WsUpdate::send` in order. A second bare receipt for the same ID is indistinguishable from admission of a new send; do not forward a frame from a closed socket to the replacement session.

Try `cargo run --example ws_exchange -- ws://127.0.0.1:15051/ my-room fresh-A hello` and a second copy with `fresh-B world`. This one-batch example exits when it receives DATA; it is not an always-available recovery participant.

## Timing and scope

The server sends native Ping at half the TTL (clamped to 1 ms–10 minutes). A solicited empty Pong refreshes only the last two distinct admitted IDs, and only if **both are still live**. At the next unanswered Ping check it drops the socket. The [managed client](../README.md#one-client-either-transport) drives the stream in the background; callers using `WsClient` must keep stepping it themselves to process Ping. It enforces handshake, write, and pending-receipt deadlines (10 s); it has no extra idle application timer. A nominal Ping interval is not a bound on actual Pong processing time.

The WS listener admits at most 256 concurrent connections including handshakes. After upgrading, send the first publication within 10 seconds; Pong alone does not reserve a slot. Frame sizes and write times are bounded, but this is not a public-service quota or a real-time guarantee. Ordered nonduplicating socket frames, distinct nonreused peer namespaces, correctly routed rooms, and a driver that keeps running are essential. Arbitrary repeated disconnects, expired rows, application crashes and finite counter exhaustion do not guarantee delivery. See the companion `rendezqueue-lean` repository for the exact extracted-Rust theorems and their assumptions; the Tokio/Tungstenite adapter, codecs, clocks and OS are outside those theorems.
