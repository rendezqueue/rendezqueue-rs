use futures_util::{SinkExt, StreamExt};
use rendezqueue::{
    Outcome, Request,
    http::{HttpServer, HttpTransport},
    wire::encode_bytes,
};
use serde_json::{Value, json};
use std::{thread, time::Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};

async fn read<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
) -> Value {
    let msg = ws.next().await.unwrap().unwrap().into_text().unwrap();
    serde_json::from_slice(msg.as_bytes()).unwrap()
}
fn frame(v: Value) -> Message {
    Message::text(v.to_string())
}

#[tokio::test]
async fn crossed_push_delivers_before_reconnect_and_replays_full() {
    use rendezqueue::websocket::WsClient;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
    let fixture = async {
        let accept = || async {
            tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap()
        };
        let mut first = accept().await;
        let opening = read(&mut first).await;
        let mut reply = opening.clone();
        reply["peer"] = json!(encode_bytes(b"b"));
        first.send(frame(reply)).await.unwrap();
        let idle = read(&mut first).await;
        assert!(idle.get("values").is_none());
        let full = read(&mut first).await;
        assert_eq!(full["values"], json!([encode_bytes(&[255])]));
        let mut crossed = opening.clone();
        crossed["next"] = json!(encode_bytes(b"B"));
        crossed["values"] = json!(["", encode_bytes(&[0, 255])]);
        first.send(frame(crossed.clone())).await.unwrap();
        drop(first);
        let mut second = accept().await;
        assert_eq!(read(&mut second).await, full);
        assert_eq!(read(&mut second).await["self"], full["next"]);
        second.send(frame(crossed)).await.unwrap();
    };
    let client = async {
        let mut c = WsClient::new(b"test".to_vec(), &endpoint, b"r".to_vec()).unwrap();
        c.connect().await.unwrap();
        assert!(c.step().await.unwrap().is_none());
        c.enqueue(vec![255]).unwrap();
        assert_eq!(c.step().await.unwrap(), Some(vec![vec![], vec![0, 255]]));
        assert_eq!(c.generation(), 1);
        c.connect().await.unwrap();
        assert!(c.step().await.unwrap().is_none());
        assert_eq!(c.generation(), 1);
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(client, fixture);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn managed_socket_replays_on_disconnect_and_ignores_duplicate_pushes() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/", listener.local_addr().unwrap());
    let mut client = rendezqueue::RendezqueueClient::with_poll_interval(
        &url,
        "room",
        "a",
        Duration::from_millis(10),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let accept = || async {
            tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap()
        };
        let mut first = accept().await;
        let opening = read(&mut first).await;
        let mut discovery = opening.clone();
        discovery["peer"] = json!(encode_bytes(b"peer"));
        first.send(frame(discovery)).await.unwrap();
        assert!(read(&mut first).await.get("values").is_none());

        // Poll and cancel recv before sending. The background read must survive.
        tokio::select! {
            biased;
            result = client.recv() => panic!("premature completion: {result:?}"),
            _ = std::future::ready(()) => (),
        }
        client.send(vec![255]).unwrap();
        let full = read(&mut first).await;
        assert_eq!(full["values"], json!([encode_bytes(&[255])]));
        let mut push = opening;
        push["next"] = json!(encode_bytes(b"successor"));
        push["values"] = json!([""]);
        drop(first);

        let mut second = accept().await;
        assert_eq!(read(&mut second).await, full);
        second.send(frame(push.clone())).await.unwrap();
        second.send(frame(push)).await.unwrap();
        assert_eq!(read(&mut second).await["self"], full["next"]);
        // A policy rejection must terminate rather than reconnect forever.
        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
        second
            .close(Some(CloseFrame {
                code: CloseCode::Policy,
                reason: "rejected".into(),
            }))
            .await
            .unwrap();
        assert_eq!(client.recv().await.unwrap(), [Vec::<u8>::new()]);
        assert_eq!(
            client.recv().await.unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        client.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn keep_alive_can_upgrade_after_buffered_http_requests() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let wait = Duration::from_secs(5);
    tokio::time::timeout(wait, async {
        let mut server = HttpServer::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr();
        let mut stream = BufReader::new(tokio::net::TcpStream::connect(addr).await.unwrap());
        let body = r#"{"room":"keep","self":"a"}"#;
        let post = format!("POST / HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        stream.write_all(post.repeat(2).as_bytes()).await.unwrap();
        for _ in 0..2 {
            assert!(server.serve_next(wait).unwrap());
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            assert!(line.starts_with("HTTP/1.1 200 "));
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" { break; }
            }
            let mut reply = vec![0; body.len()];
            stream.read_exact(&mut reply).await.unwrap();
            assert_eq!(reply, body.as_bytes());
        }
        let (mut ws, _) = tokio_tungstenite::client_async(format!("ws://{addr}/"), stream).await.unwrap();
        ws.send(frame(json!({"room":"keep","self":"b"}))).await.unwrap();
        assert_eq!(read(&mut ws).await, json!({"room":"keep","self":"b","peer":"a"}));
    }).await.unwrap();
}

#[tokio::test]
async fn crossed_http_push_and_immediate_response_keep_their_own_encodings() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut server = HttpServer::bind("127.0.0.1:0").unwrap();
        let http = HttpTransport::new(
            &format!("http://{}/", server.local_addr()),
            b"r".to_vec(),
            Duration::from_secs(2),
        )
        .unwrap();
        let addr = server.local_addr();
        // No HTTP worker is running. Upgrades and frames must progress independently.
        for path in ["/other", "/?room=r"] {
            assert!(matches!(connect_async(format!("ws://{addr}{path}")).await,
                Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status() == 404));
        }
        let (mut ws, _) = connect_async(format!("ws://{addr}/")).await.unwrap();
        let idle = json!({"room":"r","self":"a"});
        ws.send(frame(json!({"room":"r","self":"a","peer":"b"})))
            .await
            .unwrap();
        assert_eq!(read(&mut ws).await, idle);
        let owner = thread::spawn(move || {
            assert!(server.serve_next(Duration::from_secs(5)).unwrap());
            server
        });
        let outcome = tokio::task::spawn_blocking(move || {
            http.exchange(&Request {
                self_xid: b"b".to_vec(),
                peer_xid: b"a".to_vec(),
                next_xid: b"B".to_vec(),
                values: vec![vec![255], vec![]],
            })
        })
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(outcome, Outcome::Ok(_)));
        let _server = owner.join().unwrap();
        // Change the value encoding on the replacement: the crossed push still
        // belongs to the original (Latin-1) subscription.
        ws.send(frame(json!({
            "b64":1, "room":"r", "self":"a", "peer":"b", "next":"A",
            "values":[encode_bytes(b"local")],
        })))
        .await
        .unwrap();
        assert_eq!(
            read(&mut ws).await,
            json!({"room":"r","self":"a","next":"B","values":["ÿ",""]})
        );
        assert_eq!(
            read(&mut ws).await,
            json!({
                "b64":1,"room":"r","self":"a","next":"B","values":[encode_bytes(&[255]),""],
            })
        );
        ws.send(frame(json!({"room":"other","self":"a"})))
            .await
            .unwrap();
        assert!(matches!(ws.next().await, Some(Ok(Message::Close(_)))));
    })
    .await
    .unwrap();
}
