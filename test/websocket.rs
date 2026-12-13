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
async fn lost_receipt_after_crossed_push_replays_full() {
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
        first.send(frame(opening.clone())).await.unwrap();
        reply["peer"] = json!(encode_bytes(b"b"));
        first.send(frame(reply)).await.unwrap();
        let idle = read(&mut first).await;
        assert!(idle.get("values").is_none());
        first.send(frame(opening.clone())).await.unwrap();
        let full = read(&mut first).await;
        assert_eq!(full["values"], json!([encode_bytes(&[255])]));
        let mut crossed = opening.clone();
        crossed["next"] = json!(encode_bytes(b"B"));
        crossed["values"] = json!(["", encode_bytes(&[0, 255])]);
        first.send(frame(crossed.clone())).await.unwrap();
        first.close(None).await.unwrap(); // No receipt for the FULL.
        let mut second = accept().await;
        assert_eq!(read(&mut second).await, full);
        second.send(frame(opening)).await.unwrap();
        second.send(frame(crossed.clone())).await.unwrap();
        second.send(frame(crossed)).await.unwrap();
        assert_eq!(read(&mut second).await["self"], full["next"]);
    };
    let client = async {
        let mut c = WsClient::new(b"test".to_vec(), &endpoint, b"r".to_vec()).unwrap();
        c.connect().await.unwrap();
        for _ in 0..3 {
            assert!(c.step().await.unwrap().is_none());
        }
        c.enqueue(vec![255]).unwrap();
        assert!(c.step().await.unwrap().is_none());
        assert!(c.step().await.is_err());
        assert_eq!(c.generation(), 0);
        c.connect().await.unwrap();
        assert!(c.step().await.unwrap().is_none());
        assert_eq!(c.step().await.unwrap(), Some(vec![vec![], vec![0, 255]]));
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
async fn managed_socket_replays_after_a_lost_receipt_and_fences_old_pushes() {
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
        let receipt = read(&mut first).await;
        let mut discovery = receipt.clone();
        discovery["peer"] = json!(encode_bytes(b"peer"));
        first.send(frame(receipt.clone())).await.unwrap();
        first.send(frame(discovery)).await.unwrap();
        assert!(read(&mut first).await.get("values").is_none());
        first.send(frame(receipt.clone())).await.unwrap();

        // Poll and cancel recv before sending. The background read must survive.
        tokio::select! {
            biased;
            result = client.recv() => panic!("premature completion: {result:?}"),
            _ = std::future::ready(()) => (),
        }
        client.send(vec![255]).unwrap();
        let full = read(&mut first).await;
        assert_eq!(full["values"], json!([encode_bytes(&[255])]));
        let mut push = receipt.clone();
        push["next"] = json!(encode_bytes(b"successor"));
        push["values"] = json!([""]);
        first.send(frame(push.clone())).await.unwrap();
        drop(first);

        let mut second = accept().await;
        assert_eq!(read(&mut second).await, full);
        second.send(frame(receipt)).await.unwrap();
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
async fn crossed_http_publication_precedes_new_socket_receipt() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut server = HttpServer::bind("127.0.0.1:0").unwrap();
        let http = HttpTransport::new(
            &format!("http://{}/", server.local_addr()),
            b"r".to_vec(),
            Duration::from_secs(2),
        )
        .unwrap();
        let addr = server.attach_websocket("127.0.0.1:0").unwrap();
        let owner = thread::spawn(move || {
            assert!(server.serve_next(Duration::from_secs(5)).unwrap());
            server
        });
        let (mut ws, _) = connect_async(format!("ws://{addr}/")).await.unwrap();
        let receipt = json!({"room":"r","self":"a"});
        ws.send(frame(json!({"room":"r","self":"a","peer":"b"})))
            .await
            .unwrap();
        assert_eq!(read(&mut ws).await, receipt);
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
        assert_eq!(read(&mut ws).await, json!({"b64":1,"room":"r","self":"a"}));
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
