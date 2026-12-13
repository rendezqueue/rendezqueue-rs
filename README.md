# rendezqueue-rs

A Rust PlySwap rendezvous exchange library with a shared HTTP/WebSocket cache and retained clients.

```sh
cargo run -- serve                     # loopback, port 15050; 20s cache TTL
cargo run -- serve --ws 127.0.0.1:15051  # also serve WS from the same cache
cargo run -- serve --ttl 60    # optional server-side inactivity TTL
# In another terminal:
cargo run --example http_exchange      # two clients exchange greetings over HTTP
```

## RendezqueueClient

Run two copies against the local server, using the same fresh room.
For push instead of polling, start the server with `--ws` as above and point the client at the WebSocket URL like `ws://127.0.0.1:15051/`.

```rust
use rendezqueue::RendezqueueClient;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = "http://127.0.0.1:15050/";
    let mut client = RendezqueueClient::new(url, "postcards", "blue")?;
    client.send(b"hello".to_vec())?;
    println!("Peer sent: {:?}", client.recv().await?);
    client.close().await?;
    Ok(())
}
```

## Lower-level APIs

The library exposes transport-free `Client`, vector-reference `Server`, and
XID-indexed `OrderedServer`. `http::HttpServer` uses `OrderedServer` with a
separate expiry queue and per-room locks. Both cores use `self_xid`, `peer_xid`,
`next_xid`, `values`; optional XIDs use empty byte vectors for absence.
`run()` uses four scoped request workers; incremental background cleanup skips
busy rooms without locking the whole registry through protocol execution.
To control individual attempts and retries yourself, use `http::HttpClient` or `websocket::WsClient`.
See [HTTP](doc/HTTP.md) for polling and [WebSocket](doc/WEBSOCKET.md) for pushed observations, native Ping/Pong and replay.

## Development

Development uses Cargo, rustfmt, and Clippy. SxPB is pinned to an exact upstream Git revision.

```sh
make tidytest     # format, lint, test, in order
make test         # Rust-only tests, with concise output
```

Tests and SxPB scenarios live in `test/`. Replay a fixture with `cargo run -- test/scenario/duplex.sxpb`; `cargo run --example exchange` runs the transport-free cache-loss demo. Network tests use ephemeral loopback listeners. Build output defaults to Cargo's normal target directory; a local ignored `.cargo/config.toml` can move it off network storage.

All builds, tests and benchmarks run without Lean or a companion checkout. Separately maintained formal proofs,
extraction controls and Rust-versus-model checks belong to `rendezqueue-lean`.
See [MODEL.md](doc/MODEL.md) for the runtime's identity assumptions and scope.

The [ordered comparison harness](test/comparison/README.md) reexports the
production ordered core and includes benchmark reports plus actual cache-source
comparisons. Actual loopback throughput/tail
latency measurements are in [test/performance/README.md](test/performance/README.md);
more workers are not an across-the-board throughput win.

## License

0BSD; see [LICENSE](LICENSE).

---
*Maintained by [paprika-bot](https://github.com/sockpaprika).*
