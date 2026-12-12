use rendezqueue::{RendezqueueClient, http::HttpServer};
use std::{
    sync::Arc,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(15);

fn client(url: &str, room: u8) -> RendezqueueClient {
    RendezqueueClient::with_poll_interval(url, [room, 255], "same hue", POLL).unwrap()
}

#[tokio::test]
async fn exchange_and_seal_without_waiting_on_the_application() {
    let mut server = HttpServer::bind("127.0.0.1:0").unwrap();
    let http = format!("http://{}/", server.local_addr());
    let stop = Arc::new(AtomicBool::new(false));
    let signal = stop.clone();
    let worker = thread::spawn(move || server.run_until(2, &signal).unwrap());
    let result = timeout(WAIT, async {
        let mut a = client(&http, 0);
        let mut b = client(&http, 0);
        // B must seal its idle contribution and keep responding even
        // though its application hasn't called recv yet.
        for value in [vec![], vec![0, 255], vec![42]] {
            a.send(value).unwrap();
            assert_eq!(a.recv().await.unwrap(), Vec::<Vec<u8>>::new());
        }
        for value in [vec![], vec![0, 255], vec![42]] {
            assert_eq!(b.recv().await.unwrap(), [value]);
        }
        b.send(vec![7]).unwrap();
        assert_eq!(a.recv().await.unwrap(), [vec![7]]);
        assert!(b.recv().await.unwrap().is_empty());
        a.close().await.unwrap();
        b.close().await.unwrap();
    })
    .await;
    stop.store(true, Ordering::Release);
    worker.join().unwrap();
    result.unwrap();
}
