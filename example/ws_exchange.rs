//! Run two copies with the same URL and room, distinct fresh namespaces.
use rendezqueue::websocket::WsClient;
use std::io;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let [url, room, namespace, value]: [String; 4] = std::env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: ws_exchange WS-URL ROOM FRESH-NAMESPACE MESSAGE",
            )
        })?;
    let mut client = WsClient::new(namespace.into_bytes(), &url, room.into_bytes())?;
    client.enqueue(value.into_bytes())?;
    client.connect().await?;
    loop {
        if let Some(batch) = client.step().await? {
            for value in &batch {
                println!("{:?}", value);
            }
            if !batch.is_empty() {
                return Ok(());
            }
        }
    }
}
