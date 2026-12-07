//! The HTTP listeners `dev` and `serve` share: the application's, and the
//! metrics listener when one is configured. Each address is bound before
//! startup creates state or reaches PostgreSQL, and listened on only once the
//! process is ready to serve.

use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::{pin, Pin},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{serve::Listener, Router};
use hyper::{
    rt::{self, Timer},
    server::conn::http1,
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::graceful::GracefulShutdown,
    service::TowerToHyperService,
};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpSocket, TcpStream},
    task::JoinHandle,
    time::Sleep,
};
use tokio_util::sync::CancellationToken;

/// The backlog `tokio::net::TcpListener::bind` passes.
const BACKLOG: u32 = 128;

/// How long a connection's write may wait for its peer to take any of it.
/// A client that stops reading holds what its unwritten response holds, the
/// room of a change batch among it, until its connection is closed.
pub const WRITE_STALL_BOUND: Duration = Duration::from_secs(30);

/// How long a request's head may take to arrive whole, counted on a new
/// connection from its accept and on a kept-alive one from the head's first
/// byte. A connection that overruns it is closed. An idle kept-alive
/// connection is left for its peer to close, so a proxy may pool connections
/// for as long as it chooses.
pub const REQUEST_HEAD_BOUND: Duration = Duration::from_secs(10);

/// A listener's address could not be bound or listened on.
#[derive(Debug, Error)]
#[error("cannot listen on {address}: {error}{}", remedy(.error, .flag))]
pub struct ListenError {
    address: SocketAddr,
    /// The command-line flag that moves this listener.
    flag: &'static str,
    error: io::Error,
}

fn remedy(error: &io::Error, flag: &str) -> String {
    if error.kind() == io::ErrorKind::AddrInUse {
        format!("; another process holds that port, so stop it or pass another {flag}")
    } else {
        String::new()
    }
}

/// A socket bound to the HTTP address and not yet listening.
///
/// Binding first refuses a port another process holds before startup does any
/// work, and keeps the port from being taken while startup prepares. A socket
/// that is bound but not listening accepts no connection, so the process is
/// not observable as ready until [`ReservedListener::listen`].
pub struct ReservedListener {
    address: SocketAddr,
    flag: &'static str,
    socket: TcpSocket,
}

impl ReservedListener {
    /// Binds `address`. `flag` is the option that sets it, which a refusal
    /// names.
    pub fn bind(address: SocketAddr, flag: &'static str) -> Result<Self, ListenError> {
        let failed = |error: io::Error| ListenError {
            address,
            flag,
            error,
        };
        let socket = if address.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        }
        .map_err(failed)?;
        // `tokio::net::TcpListener::bind` sets this on Unix, so a port a
        // previous run left in TIME_WAIT binds here as it did there.
        #[cfg(not(windows))]
        socket.set_reuseaddr(true).map_err(failed)?;
        socket.bind(address).map_err(failed)?;
        Ok(Self {
            address,
            flag,
            socket,
        })
    }

    pub fn listen(self) -> Result<HttpListener, ListenError> {
        let Self {
            address,
            flag,
            socket,
        } = self;
        let listener = socket.listen(BACKLOG).map_err(|error| ListenError {
            address,
            flag,
            error,
        })?;
        Ok(HttpListener {
            listener,
            stall_bound: WRITE_STALL_BOUND,
            head_bound: REQUEST_HEAD_BOUND,
        })
    }
}

/// Serves the metrics listener's routes beside the application listener,
/// until `stop` is cancelled.
pub fn spawn_metrics_server(
    listener: HttpListener,
    router: Router,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(serve(listener, router, stop.cancelled_owned()))
}

/// Stops the metrics listener's server, if there is one, and returns how it
/// ended.
pub async fn stop_metrics_server(
    server: Option<JoinHandle<()>>,
    stop: &CancellationToken,
) -> io::Result<()> {
    stop.cancel();
    match server {
        Some(server) => server.await.map_err(io::Error::other),
        None => Ok(()),
    }
}

/// Serves `router` on `listener` until `stop`, then waits for every open
/// connection to finish the response it is sending.
///
/// `axum::serve` gives hyper no timer, so it bounds no request head. Each
/// connection is driven here instead, with its heads bounded by a
/// [`HeadTimer`], and over HTTP/1.1 alone: `axum::serve` also answered
/// HTTP/2 without TLS, which neither the client nor a documented proxy
/// speaks, and took upgrades, which no route asks for.
pub async fn serve(
    mut listener: HttpListener,
    router: Router,
    stop: impl Future<Output = ()> + Send,
) {
    let connections = GracefulShutdown::new();
    let mut stop = pin!(stop);
    loop {
        let (stream, peer) = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut stop => break,
        };
        let clock = Arc::new(HeadClock::new());
        let mut http = http1::Builder::new();
        http.timer(HeadTimer {
            clock: Arc::clone(&clock),
            bound: listener.head_bound,
            armed: AtomicBool::new(false),
        })
        .header_read_timeout(listener.head_bound);
        let connection = connections.watch(http.serve_connection(
            TokioIo::new(HeadClocked { io: stream, clock }),
            TowerToHyperService::new(router.clone()),
        ));
        let head_bound = listener.head_bound;
        tokio::spawn(async move {
            // A connection ends in an error when its peer leaves mid-request
            // or overruns a bound, which ends that connection alone.
            if let Err(error) = connection.await {
                if error.is_timeout() {
                    tracing::debug!(
                        %peer,
                        "closed a connection whose request head did not arrive whole within {head_bound:?}"
                    );
                }
            }
        });
    }
    drop(listener);
    connections.shutdown().await;
}

/// The listener [`serve`] takes from [`ReservedListener::listen`]: every
/// connection it accepts sends each write at once, fails a write that waits
/// longer than its stall bound, and is closed once a request head takes longer
/// than its head bound.
pub struct HttpListener {
    listener: TcpListener,
    stall_bound: Duration,
    head_bound: Duration,
}

impl HttpListener {
    async fn accept(&mut self) -> (StallBounded<TcpStream>, SocketAddr) {
        let (stream, address) = Listener::accept(&mut self.listener).await;
        send_at_once(&stream);
        (StallBounded::new(stream, self.stall_bound), address)
    }
}

/// When the head a kept-alive connection is reading began.
struct HeadClock {
    opened: Instant,
    /// Nanoseconds from `opened` to the first byte read since the connection
    /// last began to wait for a head, or [`HeadClock::WAITING`] before it.
    began: AtomicU64,
}

impl HeadClock {
    const WAITING: u64 = u64::MAX;

    fn new() -> Self {
        Self {
            opened: Instant::now(),
            began: AtomicU64::new(Self::WAITING),
        }
    }

    fn wait_for_head(&self) {
        self.began.store(Self::WAITING, Ordering::Relaxed);
    }

    fn read_some(&self) {
        if self.began.load(Ordering::Relaxed) == Self::WAITING {
            let since = u64::try_from(self.opened.elapsed().as_nanos()).unwrap_or(u64::MAX - 1);
            let _ = self.began.compare_exchange(
                Self::WAITING,
                since,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    fn began(&self) -> Option<Instant> {
        match self.began.load(Ordering::Relaxed) {
            Self::WAITING => None,
            since => Some(self.opened + Duration::from_nanos(since)),
        }
    }
}

/// The timer hyper arms on one connection each time it starts to read a
/// request head, which is the only sleep its HTTP/1 server asks for. The
/// connection's first head is bounded from that moment, as hyper bounds it.
/// A later head is bounded from its first byte, so the wait for it, however
/// long, closes nothing.
struct HeadTimer {
    clock: Arc<HeadClock>,
    bound: Duration,
    armed: AtomicBool,
}

impl Timer for HeadTimer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn rt::Sleep>> {
        TokioTimer::new().sleep(duration)
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn rt::Sleep>> {
        if !self.armed.swap(true, Ordering::Relaxed) {
            return TokioTimer::new().sleep_until(deadline);
        }
        self.clock.wait_for_head();
        Box::pin(HeadSleep {
            clock: Arc::clone(&self.clock),
            bound: self.bound,
            sleep: None,
        })
    }
}

/// Ends `bound` after the first byte of a kept-alive connection's next head.
struct HeadSleep {
    clock: Arc<HeadClock>,
    bound: Duration,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl Future for HeadSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.sleep.is_none() {
            // Before the first byte there is no deadline to wake for: hyper
            // polls this only once a read of the head is pending, and the
            // byte that ends that read wakes the connection to poll it again.
            let Some(began) = self.clock.began() else {
                return Poll::Pending;
            };
            let deadline = began + self.bound;
            self.sleep = Some(Box::pin(tokio::time::sleep_until(deadline.into())));
        }
        self.sleep
            .as_mut()
            .map_or(Poll::Pending, |sleep| sleep.as_mut().poll(cx))
    }
}

impl rt::Sleep for HeadSleep {}

/// A connection that tells its [`HeadClock`] when a read returns bytes.
struct HeadClocked<S> {
    io: S,
    clock: Arc<HeadClock>,
}

impl<S: AsyncRead + Unpin> AsyncRead for HeadClocked<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.clock.read_some();
        }
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for HeadClocked<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Turns Nagle's algorithm off, as neither tokio nor axum does. With it on, a
/// write shorter than a segment can wait for the peer to acknowledge what was
/// sent before it, one round trip on a real link.
fn send_at_once(stream: &TcpStream) {
    // Fails only for a connection that is already unusable, which its first
    // read or write reports.
    let _ = stream.set_nodelay(true);
}

/// A connection whose write fails once it has waited `bound` without the
/// peer taking any of it. The connection then closes, and what its response
/// held is given back.
pub struct StallBounded<S> {
    io: S,
    bound: Duration,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<S> StallBounded<S> {
    fn new(io: S, bound: Duration) -> Self {
        Self {
            io,
            bound,
            stalled: None,
        }
    }

    #[cfg(test)]
    fn get_ref(&self) -> &S {
        &self.io
    }

    /// `written`, or, while it is pending, a failure once it has been
    /// pending for the bound.
    fn bounded<T>(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if written.is_ready() {
            self.stalled = None;
            return written;
        }
        let bound = self.bound;
        let stalled = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(bound)));
        if stalled.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        self.stalled = None;
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the peer took none of a write within the stall bound",
        )))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for StallBounded<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for StallBounded<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.bounded(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.bounded(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let flushed = Pin::new(&mut self.io).poll_flush(cx);
        self.bounded(cx, flushed)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{Ipv4Addr, TcpStream},
        time::Duration,
    };

    use super::*;

    #[tokio::test]
    async fn a_reserved_address_accepts_nothing_until_it_listens() {
        let reserved = ReservedListener::bind((Ipv4Addr::LOCALHOST, 0).into(), "--port").unwrap();
        let address = reserved.socket.local_addr().unwrap();
        // Linux refuses the connection at once. macOS sends no reset, so a
        // connect there waits out the kernel's timeout; a listening socket on
        // loopback accepts well within the bound.
        assert!(
            TcpStream::connect_timeout(&address, Duration::from_millis(200)).is_err(),
            "a bound socket that is not listening must accept no connection"
        );

        let mut listener = reserved.listen().unwrap();
        let connected = TcpStream::connect(address).unwrap();
        let (_, peer) = listener.accept().await;
        assert_eq!(peer, connected.local_addr().unwrap());
    }

    #[tokio::test]
    async fn every_accepted_connection_sends_each_write_at_once() {
        let reserved = ReservedListener::bind((Ipv4Addr::LOCALHOST, 0).into(), "--port").unwrap();
        let address = reserved.socket.local_addr().unwrap();
        let mut listener = reserved.listen().unwrap();
        let _connected = TcpStream::connect(address).unwrap();
        let (accepted, _) = listener.accept().await;
        assert!(
            accepted.get_ref().nodelay().unwrap(),
            "Nagle's algorithm is on"
        );
    }

    /// Holds its body's bytes and says when they are given back.
    struct Signalled {
        bytes: Vec<u8>,
        dropped: std::sync::mpsc::Sender<()>,
    }

    impl AsRef<[u8]> for Signalled {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for Signalled {
        fn drop(&mut self) {
            let _ = self.dropped.send(());
        }
    }

    /// A write fails once it alone has waited out the bound: waits that the
    /// peer ends by taking some of what was written do not add up.
    #[tokio::test]
    async fn a_write_fails_once_it_has_waited_out_the_bound_on_its_own() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let bound = Duration::from_millis(300);
        let (writer, mut reader) = tokio::io::duplex(16);
        let mut bounded = StallBounded::new(writer, bound);
        bounded.write_all(&[1; 16]).await.unwrap();
        for _ in 0..3 {
            let taken = async {
                tokio::time::sleep(bound / 2).await;
                let mut taken = [0; 16];
                reader.read_exact(&mut taken).await.unwrap();
            };
            let (written, ()) = tokio::join!(bounded.write_all(&[2; 16]), taken);
            written.unwrap();
        }

        let started = std::time::Instant::now();
        let wait = 10 * bound;
        let plain = tokio::time::timeout(wait, bounded.write(&[3; 16]))
            .await
            .expect("a plain write stalled past the bound")
            .unwrap_err();
        let vectored =
            tokio::time::timeout(wait, bounded.write_vectored(&[io::IoSlice::new(&[4; 16])]))
                .await
                .expect("a vectored write stalled past the bound")
                .unwrap_err();
        assert_eq!(
            (plain.kind(), vectored.kind()),
            (io::ErrorKind::TimedOut, io::ErrorKind::TimedOut)
        );
        assert!(started.elapsed() >= 2 * bound);
    }

    /// A response its client reads arrives whole however long that takes,
    /// and one its client has stopped reading is given back once a write has
    /// waited out the stall bound.
    #[tokio::test]
    async fn a_connection_whose_peer_takes_nothing_for_the_stall_bound_is_closed() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        const BODY: usize = 16 * 1024 * 1024;
        let bound = Duration::from_millis(300);
        let reserved = ReservedListener::bind((Ipv4Addr::LOCALHOST, 0).into(), "--port").unwrap();
        let address = reserved.socket.local_addr().unwrap();
        let mut listener = reserved.listen().unwrap();
        assert_eq!(listener.stall_bound, WRITE_STALL_BOUND);
        listener.stall_bound = bound;
        let (dropped, released) = std::sync::mpsc::channel();
        // Some local tools send a request to every new loopback port. Serving
        // the body at a path of its own keeps their requests from building
        // one, whose release the test would take for the stalled response's.
        let router = Router::new().route(
            "/body",
            axum::routing::get(move || {
                let dropped = dropped.clone();
                async move {
                    axum::body::Bytes::from_owner(Signalled {
                        bytes: vec![7; BODY],
                        dropped,
                    })
                }
            }),
        );
        tokio::spawn(serve(listener, router, std::future::pending()));
        let request = format!("GET /body HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\n\r\n");

        let started = std::time::Instant::now();
        let mut reading = tokio::net::TcpStream::connect(address).await.unwrap();
        reading.write_all(request.as_bytes()).await.unwrap();
        let mut received = 0;
        let mut buffer = vec![0; 256 * 1024];
        loop {
            let read = reading.read(&mut buffer).await.unwrap();
            if read == 0 {
                break;
            }
            received += read;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(received > BODY, "the reading client got {received} bytes");
        assert!(
            started.elapsed() > bound,
            "the read took {:?}",
            started.elapsed()
        );
        released.recv_timeout(Duration::from_secs(5)).unwrap();

        let started = std::time::Instant::now();
        let mut stopped = tokio::net::TcpStream::connect(address).await.unwrap();
        stopped.write_all(request.as_bytes()).await.unwrap();
        let waited = tokio::task::spawn_blocking(move || {
            released
                .recv_timeout(Duration::from_secs(20))
                .map(|()| started.elapsed())
        })
        .await
        .unwrap()
        .expect("the stalled response is given back");
        assert!(waited >= bound, "given back after {waited:?}");
        drop(stopped);
    }

    /// Serves `router` with `head_bound` and returns its address.
    async fn served_with_head_bound(head_bound: Duration, router: Router) -> SocketAddr {
        let reserved = ReservedListener::bind((Ipv4Addr::LOCALHOST, 0).into(), "--port").unwrap();
        let address = reserved.socket.local_addr().unwrap();
        let mut listener = reserved.listen().unwrap();
        assert_eq!(listener.head_bound, REQUEST_HEAD_BOUND);
        listener.head_bound = head_bound;
        tokio::spawn(serve(listener, router, std::future::pending()));
        address
    }

    /// What is logged on this thread, which a current-thread test runtime
    /// shares with the connections it serves.
    #[derive(Clone, Default)]
    struct Logged(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for Logged {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Logged {
        /// Captures every level down to `debug` until the guard drops.
        fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
            let logged = Self::default();
            let writer = logged.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            (logged, tracing::subscriber::set_default(subscriber))
        }

        /// The lines that report a close on the head bound, once `count` of
        /// them are in or `wait` has passed.
        async fn head_closes(&self, count: usize, wait: Duration) -> Vec<String> {
            let read = || {
                String::from_utf8_lossy(&self.0.lock().unwrap())
                    .lines()
                    .filter(|line| line.contains("request head did not arrive"))
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            };
            let _ = tokio::time::timeout(wait, async {
                while read().len() < count {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            read()
        }
    }

    /// What `stream` reads until its peer closes or resets it, and when that
    /// was, or `None` if the peer has done neither after `wait`.
    async fn read_until_closed(
        stream: &mut (impl tokio::io::AsyncRead + Unpin),
        wait: Duration,
    ) -> Option<(String, std::time::Instant)> {
        use tokio::io::AsyncReadExt as _;

        let mut received = Vec::new();
        match tokio::time::timeout(wait, stream.read_to_end(&mut received)).await {
            Err(_) => return None,
            Ok(Ok(_)) => {}
            // A peer that closes with bytes it never read resets instead.
            Ok(Err(error)) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
        }
        Some((
            String::from_utf8_lossy(&received).into_owned(),
            std::time::Instant::now(),
        ))
    }

    /// A new connection whose head has not arrived whole within the bound is
    /// closed, however steadily its bytes trickle in, and so is one that sends
    /// nothing. Each close is logged with its peer's address; a peer that
    /// leaves mid-head is not.
    #[tokio::test]
    async fn a_connection_that_sends_no_whole_head_within_the_bound_is_closed() {
        use tokio::io::AsyncWriteExt as _;

        let (logged, _guard) = Logged::capture();
        let bound = Duration::from_millis(300);
        let wait = 10 * bound;
        let router = Router::new().route("/", axum::routing::get(|| async { "served" }));
        let address = served_with_head_bound(bound, router).await;

        let started = std::time::Instant::now();
        let trickling = tokio::net::TcpStream::connect(address).await.unwrap();
        let trickling_peer = trickling.local_addr().unwrap();
        let (mut answered, mut trickling) = trickling.into_split();
        let mut silent = tokio::net::TcpStream::connect(address).await.unwrap();
        let silent_peer = silent.local_addr().unwrap();
        let mut leaving = tokio::net::TcpStream::connect(address).await.unwrap();
        let leaving_peer = leaving.local_addr().unwrap();
        leaving
            .write_all(b"GET / HTTP/1.1\r\nhost: ")
            .await
            .unwrap();
        drop(leaving);
        let trickled = async {
            let trickle = async {
                for byte in b"GET / HTTP/1.1\r\nhost: localhost\r\nx-padding: " {
                    if trickling.write_all(&[*byte]).await.is_err() {
                        break;
                    }
                    tokio::time::sleep(bound / 8).await;
                }
                std::future::pending::<()>().await;
            };
            // Read first, so no byte is written after the answer is in.
            tokio::select! {
                biased;
                read = read_until_closed(&mut answered, wait) => read,
                () = trickle => unreachable!(),
            }
        };
        let (trickled, silent) = tokio::join!(trickled, read_until_closed(&mut silent, wait));
        for (closed, kind) in [(trickled, "trickling"), (silent, "silent")] {
            let (answer, closed) = closed.unwrap_or_else(|| panic!("a {kind} head is still read"));
            assert_eq!(answer, "", "{kind}");
            assert!(closed - started >= bound, "{kind}");
        }

        let closes = logged.head_closes(2, wait).await;
        assert_eq!(closes.len(), 2, "{closes:#?}");
        for peer in [trickling_peer, silent_peer] {
            let named = format!("peer={peer}");
            assert!(
                closes
                    .iter()
                    .any(|line| line.contains("DEBUG calque::listen:") && line.contains(&named)),
                "{named} in {closes:#?}"
            );
        }
        let left = format!("peer={leaving_peer}");
        assert!(
            !closes.iter().any(|line| line.contains(&left)),
            "{closes:#?}"
        );
    }

    /// Reads one answer to `GET /` from `stream`.
    async fn served(stream: &mut tokio::net::TcpStream, wait: Duration) -> String {
        use tokio::io::AsyncReadExt as _;

        let mut answer = Vec::new();
        let mut buffer = [0; 1024];
        tokio::time::timeout(wait, async {
            while !answer.ends_with(b"served") {
                let read = stream.read(&mut buffer).await.unwrap();
                assert_ne!(read, 0, "closed after {answer:?}");
                answer.extend_from_slice(&buffer[..read]);
            }
        })
        .await
        .expect("no answer");
        String::from_utf8(answer).unwrap()
    }

    /// A kept-alive connection may wait for its next request longer than the
    /// head bound, and that request's head is then bounded from its first
    /// byte.
    #[tokio::test]
    async fn a_kept_alive_connection_bounds_its_next_head_from_its_first_byte() {
        use tokio::io::AsyncWriteExt as _;

        let (logged, _guard) = Logged::capture();
        let bound = Duration::from_millis(500);
        let wait = 10 * bound;
        let router = Router::new().route("/", axum::routing::get(|| async { "served" }));
        let address = served_with_head_bound(bound, router).await;
        let mut connection = tokio::net::TcpStream::connect(address).await.unwrap();
        let peer = connection.local_addr().unwrap();
        for _ in 0..2 {
            connection
                .write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n")
                .await
                .unwrap();
            let answer = served(&mut connection, wait).await;
            assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
            tokio::time::sleep(3 * bound).await;
        }

        let (mut answered, mut trickling) = connection.into_split();
        let first_byte = std::time::Instant::now();
        let trickle = async {
            for byte in b"GET / HTTP/1.1\r\nhost: localhost\r\nx-padding: " {
                if trickling.write_all(&[*byte]).await.is_err() {
                    break;
                }
                tokio::time::sleep(bound / 8).await;
            }
            std::future::pending::<()>().await;
        };
        let (answer, closed) = tokio::select! {
            biased;
            read = read_until_closed(&mut answered, wait) => read,
            () = trickle => unreachable!(),
        }
        .expect("a trickled head on a kept-alive connection is still read");
        assert_eq!(answer, "");
        assert!(closed - first_byte >= bound);
        let closes = logged.head_closes(1, wait).await;
        assert_eq!(closes.len(), 1, "{closes:#?}");
        assert!(closes[0].contains(&format!("peer={peer}")), "{closes:#?}");
    }

    /// Sends one chunk each `interval`, `left` times.
    struct Paced {
        left: usize,
        interval: Duration,
        next: Pin<Box<Sleep>>,
    }

    impl hyper::body::Body for Paced {
        type Data = axum::body::Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
            if self.left == 0 {
                return Poll::Ready(None);
            }
            if self.next.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.left -= 1;
            let next = tokio::time::Instant::now() + self.interval;
            self.next.as_mut().reset(next);
            Poll::Ready(Some(Ok(hyper::body::Frame::data(
                axum::body::Bytes::from_static(b"chunk\n"),
            ))))
        }
    }

    /// A response the server sends for longer than the head bound, as a
    /// change stream is sent, arrives whole, and its connection then serves
    /// the next request.
    #[tokio::test]
    async fn a_response_that_outlasts_the_head_bound_arrives_whole() {
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};

        const CHUNKS: usize = 4;
        let bound = Duration::from_millis(500);
        let router = Router::new().route(
            "/stream",
            axum::routing::get(move || async move {
                axum::body::Body::new(Paced {
                    left: CHUNKS,
                    interval: bound / 2,
                    next: Box::pin(tokio::time::sleep(bound / 2)),
                })
            }),
        );
        let address = served_with_head_bound(bound, router).await;
        let request = b"GET /stream HTTP/1.1\r\nhost: localhost\r\n\r\n";
        let mut connection =
            tokio::io::BufReader::new(tokio::net::TcpStream::connect(address).await.unwrap());

        for _ in 0..2 {
            let started = std::time::Instant::now();
            let exchange = async {
                connection.get_mut().write_all(request).await.unwrap();
                let mut head = String::new();
                loop {
                    let mut line = String::new();
                    let read = connection.read_line(&mut line).await.unwrap();
                    assert_ne!(read, 0, "closed after {head}");
                    head.push_str(&line);
                    if line == "\r\n" {
                        break;
                    }
                }
                assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
                assert!(head.contains("transfer-encoding: chunked"), "{head}");
                let mut chunks = 0;
                loop {
                    let mut size = String::new();
                    connection.read_line(&mut size).await.unwrap();
                    let size = usize::from_str_radix(size.trim_end(), 16).unwrap();
                    let mut data = vec![0; size + 2];
                    connection.read_exact(&mut data).await.unwrap();
                    if size == 0 {
                        break;
                    }
                    assert_eq!(&data[..size], b"chunk\n");
                    chunks += 1;
                }
                chunks
            };
            let chunks = tokio::time::timeout(4 * CHUNKS as u32 * bound, exchange)
                .await
                .expect("the response stalled");
            assert_eq!(chunks, CHUNKS);
            assert!(started.elapsed() > bound, "sent in {:?}", started.elapsed());
        }
    }

    #[test]
    fn a_held_port_is_refused_with_its_address_and_the_flag_that_moves_it() {
        let holder = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = holder.local_addr().unwrap();

        let Err(error) = ReservedListener::bind(address, "--metrics-port") else {
            panic!("{address} is held, and binding it must fail");
        };
        assert_eq!(error.error.kind(), io::ErrorKind::AddrInUse);
        let message = error.to_string();
        assert!(
            message.starts_with(&format!("cannot listen on {address}: ")),
            "{message}"
        );
        assert!(
            message.ends_with("pass another --metrics-port"),
            "{message}"
        );
    }
}
