//! Read one HTTP/1 head before choosing the owner of the connection.
//! HTTP workers own complete RPCs. Upgrades stay on the I/O thread.
use super::{Rooms, wire, ws};
use std::{
    io,
    net::{SocketAddr, TcpListener, ToSocketAddrs},
    sync::Arc,
    thread,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    runtime::Handle,
    sync::{Mutex, Semaphore, mpsc, oneshot},
    time::{sleep, timeout},
};
use tokio_tungstenite::tungstenite::http::{
    HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Version, header,
};

pub(super) type Stream = BufReader<TcpStream>;

pub(super) struct Incoming {
    pub stream: Stream,
    pub method: Method,
    pub target: String,
    pub headers: HeaderMap,
    pub version: Version,
}

impl Incoming {
    pub fn single(&self, name: HeaderName) -> Option<&HeaderValue> {
        let mut values = self.headers.get_all(name).iter();
        let value = values.next()?;
        values.next().is_none().then_some(value)
    }

    pub async fn reject(mut self, status: StatusCode) -> io::Result<()> {
        let response =
            format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        self.stream.write_all(response.as_bytes()).await
    }

    pub fn connection_token(&self, name: &str) -> bool {
        self.headers
            .get_all(header::CONNECTION)
            .iter()
            .any(|value| {
                value.to_str().is_ok_and(|s| {
                    s.split(',')
                        .any(|token| token.trim().eq_ignore_ascii_case(name))
                })
            })
    }

    pub fn upgrade(&self) -> bool {
        self.headers.contains_key(header::UPGRADE) || self.connection_token("upgrade")
    }
}

// Keep the raw target (including a potentially large query room) and every
// header occurrence. Admission must see even identical duplicate lengths.
async fn read_head(mut stream: Stream) -> io::Result<Incoming> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    let mut bytes = Vec::new();
    let mut input = (&mut stream).take((wire::REQUEST_LIMIT + 65536) as u64);
    loop {
        let n = input.read_until(b'\n', &mut bytes).await?;
        if n == 0 || !bytes.ends_with(b"\r\n") {
            return Err(invalid());
        }
        if n == 2 {
            break;
        }
    }
    let mut fields = [httparse::EMPTY_HEADER; 128];
    let mut head = httparse::Request::new(&mut fields);
    if head.parse(&bytes).map_err(|_| invalid())? != httparse::Status::Complete(bytes.len()) {
        return Err(invalid());
    }
    let mut headers = HeaderMap::new();
    for h in head.headers {
        headers.append(
            HeaderName::from_bytes(h.name.as_bytes()).map_err(|_| invalid())?,
            HeaderValue::from_bytes(h.value).map_err(|_| invalid())?,
        );
    }
    Ok(Incoming {
        stream,
        target: head.path.ok_or_else(invalid)?.into(),
        method: head
            .method
            .ok_or_else(invalid)?
            .parse()
            .map_err(|_| invalid())?,
        version: if head.version == Some(1) {
            Version::HTTP_11
        } else {
            Version::HTTP_10
        },
        headers,
    })
}

struct Router {
    http: mpsc::Sender<Incoming>,
    rooms: Arc<Rooms>,
    slots: Semaphore,
}

impl Router {
    async fn route(self: Arc<Self>, stream: Stream) -> io::Result<()> {
        let request = timeout(ws::IO_LIMIT, read_head(stream)).await??;
        if request.method != Method::GET || !request.upgrade() {
            return match self.http.try_send(request) {
                Ok(()) => Ok(()),
                Err(e) => e.into_inner().reject(StatusCode::SERVICE_UNAVAILABLE).await,
            };
        }
        if request.target != wire::ROUTE {
            return request.reject(StatusCode::NOT_FOUND).await;
        }
        let Ok(_slot) = self.slots.try_acquire() else {
            return request.reject(StatusCode::SERVICE_UNAVAILABLE).await;
        };
        ws::connection(request, self.rooms.clone()).await
    }
}

pub(super) struct Listener {
    pub addr: SocketAddr,
    pub runtime: Handle,
    router: Arc<Router>,
    requests: Mutex<mpsc::Receiver<Incoming>>,
    stop: Option<oneshot::Sender<()>>,
    owner: Option<thread::JoinHandle<io::Result<()>>>,
}

impl Listener {
    pub fn start(addr: impl ToSocketAddrs, rooms: Arc<Rooms>) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let runtime = rt.handle().clone();
        let (stop, shutdown) = oneshot::channel();
        let listener = {
            let _entered = rt.enter();
            tokio::net::TcpListener::from_std(listener)?
        };
        let (http, requests) = mpsc::channel(256);
        let router = Arc::new(Router {
            http,
            rooms,
            slots: Semaphore::new(ws::MAX_CONNECTIONS),
        });
        let accept = router.clone();
        let owner = thread::Builder::new()
            .name("plyswap-io".into())
            .spawn(move || rt.block_on(serve(listener, accept, shutdown)))?;
        Ok(Self {
            addr,
            runtime,
            router,
            requests: Mutex::new(requests),
            stop: Some(stop),
            owner: Some(owner),
        })
    }

    pub fn recv_timeout(&self, wait: Duration) -> io::Result<Option<Incoming>> {
        let request = self.runtime.block_on(async {
            timeout(wait, async { self.requests.lock().await.recv().await }).await
        });
        if self.owner.as_ref().is_some_and(|t| t.is_finished()) {
            return Err(io::Error::other("PlySwap listener stopped"));
        }
        Ok(request.unwrap_or(None))
    }

    pub fn reuse(&self, stream: Stream) {
        self.runtime.spawn(self.router.clone().route(stream));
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
    router: Arc<Router>,
    mut shutdown: oneshot::Receiver<()>,
) -> io::Result<()> {
    loop {
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            stream = listener.accept() => match stream {
                Ok((stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    tokio::spawn(router.clone().route(BufReader::new(stream)));
                }
                Err(e) if matches!(e.kind(), io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted) => continue,
                Err(e) => {
                    eprintln!("PlySwap accept failed: {e}");
                    sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }
}
