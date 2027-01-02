//! The proxy: accepts clients, connects each to the upstream server and
//! forwards the stream in both directions, one decoded frame at a time.
//!
//! Every complete frame is decoded and, unless a rule says otherwise,
//! forwarded byte for byte. `SSLRequest` and `GSSENCRequest` are answered with
//! `N` and never reach the server (this proxy speaks plain TCP only).
//!
//! Both directions of a connection are served by one task. A rule therefore
//! sees the whole conversation in order, with no locking, and a delay holds up
//! both directions (see [`Action::Delay`](crate::Action::Delay)) unless it is
//! one way ([`Action::DelayOneWay`](crate::Action::DelayOneWay)).

use std::fmt;
use std::io::{self, Read};
use std::net::{Shutdown, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::Instant;

use crate::event::{Event, EventSink};
use crate::frame::{
    BackendDecoder, BackendMessage, DEFAULT_MAX_FRAME_LEN, FrameError, FrontendDecoder,
    FrontendFrame, FrontendMessage, StartupKind,
};
use crate::rng::Rng;
use crate::rule::Rule;
use crate::session::{Session, Step};

/// Which way a frame was travelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// From the client towards the server.
    Frontend,
    /// From the server towards the client.
    Backend,
}

/// Why a connection ended abnormally.
#[derive(Debug)]
pub enum ProxyError {
    /// The upstream server could not be reached.
    Connect(io::Error),
    /// A socket failed.
    Io(io::Error),
    /// One side sent bytes that are not valid frames.
    Frame {
        /// The side that sent them.
        direction: Direction,
        /// What was wrong.
        error: FrameError,
    },
}

impl fmt::Display for ProxyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(e) => write!(f, "cannot connect to the upstream server: {e}"),
            Self::Io(e) => write!(f, "socket error: {e}"),
            Self::Frame { direction, error } => write!(f, "{direction:?} stream: {error}"),
        }
    }
}

impl std::error::Error for ProxyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connect(e) | Self::Io(e) => Some(e),
            Self::Frame { error, .. } => Some(error),
        }
    }
}

/// What one connection carried.
///
/// A message of which [`Action::CutInside`](crate::Action::CutInside) sent a
/// part did not arrive and is not counted as forwarded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectionStats {
    /// Frames forwarded from the client to the server.
    pub frontend_frames: u64,
    /// Frames forwarded from the server to the client.
    pub backend_frames: u64,
    /// `SSLRequest` and `GSSENCRequest` frames answered with `N`.
    pub declined_encryption_requests: u64,
    /// Times a rule fired on this connection.
    pub faults: u64,
    /// Frames from the server that were swallowed by [`Action::DropReply`](crate::Action::DropReply).
    pub swallowed_frames: u64,
    /// True if a rule closed the connection.
    pub cut: bool,
}

/// What every connection of a proxy shares.
#[derive(Debug, Clone)]
struct Settings {
    upstream: String,
    max_frame_len: usize,
    rules: Arc<Vec<Rule>>,
    seed: u64,
    events: EventSink,
}

/// A listening proxy in front of one upstream server.
///
/// ```no_run
/// use pg_faults::{Event, Proxy, Rule};
///
/// # async fn demo() -> std::io::Result<()> {
/// let mut proxy = Proxy::bind("127.0.0.1:6432", "127.0.0.1:5432")
///     .await?
///     .with_rule(Rule::drop_commit_reply())
///     .with_seed(7);
/// let mut events = proxy.events();
/// tokio::spawn(proxy.run());
/// while let Some(event) = events.recv().await {
///     if let Event::Fault(fault) = event {
///         println!("{fault:?}");
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Proxy {
    listener: TcpListener,
    settings: Settings,
    connections: AtomicU64,
}

impl Proxy {
    /// Listens on `listen` and forwards to `upstream` (`host:port`).
    ///
    /// The upstream address is resolved for each connection, not here. The
    /// proxy has no rules until [`with_rule`](Self::with_rule) adds some, and
    /// a seed taken from the clock (see [`seed`](Self::seed)).
    pub async fn bind(listen: impl ToSocketAddrs, upstream: impl Into<String>) -> io::Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        Ok(Self {
            listener: TcpListener::bind(listen).await?,
            settings: Settings {
                upstream: upstream.into(),
                max_frame_len: DEFAULT_MAX_FRAME_LEN,
                rules: Arc::new(Vec::new()),
                // Run the clock through the generator so that two proxies
                // bound a nanosecond apart do not get neighbouring seeds.
                seed: Rng::new(nanos).next_u64(),
                events: EventSink::default(),
            },
            connections: AtomicU64::new(0),
        })
    }

    /// Sets the limit for the length field of a frame, in both directions.
    pub fn with_max_frame_len(mut self, max: usize) -> Self {
        self.settings.max_frame_len = max;
        self
    }

    /// Adds a rule. Rules are checked in the order they are added.
    pub fn with_rule(mut self, rule: Rule) -> Self {
        Arc::make_mut(&mut self.settings.rules).push(rule);
        self
    }

    /// Adds several rules, in order.
    pub fn with_rules(mut self, rules: impl IntoIterator<Item = Rule>) -> Self {
        Arc::make_mut(&mut self.settings.rules).extend(rules);
        self
    }

    /// Sets the seed for every random choice: probabilistic rules and jittered
    /// delays. The same seed and the same conversation give the same faults.
    ///
    /// Each connection draws from its own generator, derived from the seed and
    /// the connection's number (the order the proxy accepted them in), so
    /// concurrent connections do not disturb each other's choices.
    pub fn with_seed(mut self, seed: u64) -> Self {
        self.settings.seed = seed;
        self
    }

    /// The seed in use. When none was set it comes from the clock: log it to
    /// repeat a run.
    pub fn seed(&self) -> u64 {
        self.settings.seed
    }

    /// Sends every [`Event`] to `handler`, replacing any earlier handler or
    /// channel.
    ///
    /// The handler runs on the task that serves the connection, before a fault
    /// takes effect, and holds that connection up while it runs: keep it quick
    /// and do not block in it. A panic in it ends the connection's task.
    pub fn with_event_handler(mut self, handler: impl Fn(Event) + Send + Sync + 'static) -> Self {
        self.settings.events = EventSink::new(handler);
        self
    }

    /// Returns a channel that receives every [`Event`], replacing any earlier
    /// handler or channel. The channel is unbounded: drain it, or drop it to
    /// stop the events piling up.
    pub fn events(&mut self) -> UnboundedReceiver<Event> {
        let (tx, rx) = unbounded_channel();
        self.settings.events = EventSink::new(move |event| {
            // A dropped receiver means nobody is listening any more.
            let _ = tx.send(event);
        });
        rx
    }

    /// The address the proxy listens on (useful after binding port 0).
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves one connection and returns what it carried.
    ///
    /// [`Event::Connected`] and [`Event::Fault`] are reported as usual;
    /// [`Event::Closed`] is not, because the outcome is the return value.
    pub async fn accept_one(&self) -> Result<ConnectionStats, ProxyError> {
        let (client, peer) = self.listener.accept().await.map_err(ProxyError::Io)?;
        let connection = self.connections.fetch_add(1, Ordering::Relaxed) + 1;
        self.settings.events.emit(Event::Connected {
            connection,
            client: peer,
        });
        serve_connection(client, self.settings.clone(), connection).await
    }

    /// Serves connections until accepting fails for good.
    ///
    /// An accept error that passes (no free file descriptors, a client that
    /// reset before it was accepted) does not end the loop: it is reported as
    /// [`Event::AcceptFailed`] and the proxy tries again after a short wait,
    /// 50 ms at first, doubling to at most 1 s while the errors keep coming.
    /// Any other accept error is returned.
    ///
    /// Each connection runs in its own task. How each one ended is reported
    /// as an [`Event::Closed`]; without a handler or channel it is discarded.
    pub async fn run(self) -> io::Result<()> {
        loop {
            let (client, peer) = accept_retrying(
                || self.listener.accept(),
                &self.settings.events,
                ACCEPT_RETRY_BASE,
                ACCEPT_RETRY_CAP,
            )
            .await?;
            let connection = self.connections.fetch_add(1, Ordering::Relaxed) + 1;
            let settings = self.settings.clone();
            settings.events.emit(Event::Connected {
                connection,
                client: peer,
            });
            tokio::spawn(async move {
                let events = settings.events.clone();
                let outcome = serve_connection(client, settings, connection).await;
                events.emit(Event::Closed {
                    connection,
                    outcome,
                });
            });
        }
    }
}

/// First wait after a failed accept, doubled for each failure in a row.
const ACCEPT_RETRY_BASE: Duration = Duration::from_millis(50);
/// Longest wait between two accept attempts.
const ACCEPT_RETRY_CAP: Duration = Duration::from_secs(1);

/// OS error codes of `accept` failures that pass, which `io::ErrorKind` does
/// not name. Only the platforms whose numbers are known are listed; elsewhere
/// the error kinds above them and `EMFILE`/`ENFILE` are all that is recognised.
#[cfg(unix)]
const TRANSIENT_OS_ERRORS: &[i32] = &[
    24, // EMFILE: this process is out of file descriptors
    23, // ENFILE: the system is out of file descriptors
    #[cfg(target_os = "linux")]
    105, // ENOBUFS
    #[cfg(target_os = "linux")]
    71, // EPROTO
    #[cfg(target_os = "linux")]
    100, // ENETDOWN
    #[cfg(target_os = "linux")]
    101, // ENETUNREACH
    #[cfg(target_os = "linux")]
    112, // EHOSTDOWN
    #[cfg(target_os = "linux")]
    113, // EHOSTUNREACH
    #[cfg(target_os = "linux")]
    92, // ENOPROTOOPT
    #[cfg(target_os = "linux")]
    95, // EOPNOTSUPP
    #[cfg(target_os = "linux")]
    64, // ENONET
    #[cfg(target_os = "macos")]
    55, // ENOBUFS
    #[cfg(target_os = "macos")]
    100, // EPROTO
    #[cfg(target_os = "macos")]
    50, // ENETDOWN
    #[cfg(target_os = "macos")]
    51, // ENETUNREACH
    #[cfg(target_os = "macos")]
    64, // EHOSTDOWN
    #[cfg(target_os = "macos")]
    65, // EHOSTUNREACH
    #[cfg(target_os = "macos")]
    42, // ENOPROTOOPT
    #[cfg(target_os = "macos")]
    102, // EOPNOTSUPP
];

#[cfg(not(unix))]
const TRANSIENT_OS_ERRORS: &[i32] = &[];

/// Whether a failed `accept` is worth another try.
///
/// Running out of file descriptors, a client that reset or gave up before it
/// was accepted, a firewall that refuses one connection and the network errors
/// that `accept(2)` lists as "retry" all pass. Anything else (a closed or
/// invalid listener, a bad argument, an error this function does not know)
/// ends [`Proxy::run`]: retrying a permanent error would only spin.
fn is_transient_accept_error(e: &io::Error) -> bool {
    use io::ErrorKind::*;
    matches!(
        e.kind(),
        ConnectionAborted
            | ConnectionReset
            | ConnectionRefused
            | TimedOut
            | Interrupted
            | WouldBlock
            | OutOfMemory
            | PermissionDenied
    ) || e
        .raw_os_error()
        .is_some_and(|code| TRANSIENT_OS_ERRORS.contains(&code))
}

/// The wait after the `failures`-th failed accept in a row (counted from 1):
/// `base`, doubled for each further failure, never more than `cap`.
fn accept_retry_delay(base: Duration, cap: Duration, failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(31);
    base.saturating_mul(1u32 << doublings).min(cap)
}

/// Accepts with `accept`, retrying after a transient error.
///
/// Each transient error is reported as [`Event::AcceptFailed`], then the task
/// sleeps (see [`accept_retry_delay`]) and tries again. Any other error is
/// returned at once.
async fn accept_retrying<T, Fut>(
    mut accept: impl FnMut() -> Fut,
    events: &EventSink,
    base: Duration,
    cap: Duration,
) -> io::Result<T>
where
    Fut: std::future::Future<Output = io::Result<T>>,
{
    let mut failures = 0u32;
    loop {
        match accept().await {
            Err(error) if is_transient_accept_error(&error) => {
                failures = failures.saturating_add(1);
                let retry_in = accept_retry_delay(base, cap, failures);
                events.emit(Event::AcceptFailed { error, retry_in });
                tokio::time::sleep(retry_in).await;
            }
            other => return other,
        }
    }
}

/// A peer that went away is the normal end of a connection, not a failure.
fn is_disconnect(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
    )
}

fn io_error(e: io::Error) -> Result<(), ProxyError> {
    if is_disconnect(&e) {
        Ok(())
    } else {
        Err(ProxyError::Io(e))
    }
}

/// The most that is read and discarded when a socket is closed in order.
const CLOSE_DRAIN_MAX: usize = 16 << 20;

/// Closes a socket so that what was written to it still arrives. This is how a
/// rule cuts a connection, once for each side.
///
/// Closing a socket that holds unread bytes resets the connection, and a reset
/// can discard data that is still queued for the peer. So this ends the stream
/// first, then reads what has already arrived and throws it away. It does not
/// wait: bytes that arrive later still cause a reset.
fn close_in_order(rx: OwnedReadHalf, tx: OwnedWriteHalf) {
    // Plain non-blocking reads, because tokio's `try_read` reports nothing to
    // read until the runtime has polled the socket again.
    let Ok(Ok(mut socket)) = rx.reunite(tx).map(TcpStream::into_std) else {
        return;
    };
    let _ = socket.shutdown(Shutdown::Write);
    let mut scratch = [0u8; 16 * 1024];
    let mut drained = 0;
    while drained < CLOSE_DRAIN_MAX {
        match socket.read(&mut scratch) {
            Ok(n) if n > 0 => drained += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            _ => break,
        }
    }
}

/// What happened when a message was dealt with.
struct Delivered {
    /// The whole message was written to the other side, not only a part of it.
    forwarded: bool,
    /// The connection must be closed now.
    cut: bool,
}

/// A message kept back by a one-way delay. Until it is over, its direction is
/// not read, so nothing overtakes the message.
struct Held<M> {
    message: M,
    until: Instant,
}

/// Reports the fault of a verdict that holds the message's own direction only,
/// and returns when the message may go. `None` for every other verdict, which
/// is then [`deliver`]'s to apply.
fn hold_until(step: &mut Step, events: &EventSink, stats: &mut ConnectionStats) -> Option<Instant> {
    if !step.one_way {
        return None;
    }
    let wait = step.delay?;
    if let Some(fault) = step.fault.take() {
        stats.faults += 1;
        events.emit(Event::Fault(fault));
    }
    let now = Instant::now();
    // A wait too long for the clock is as good as a year.
    Some(
        now.checked_add(wait)
            .unwrap_or(now + Duration::from_secs(31_536_000)),
    )
}

/// Ends when the held message may go; never, when none is held.
async fn released<M>(held: &Option<Held<M>>) {
    match held {
        Some(held) => tokio::time::sleep_until(held.until).await,
        None => std::future::pending().await,
    }
}

/// What woke the task of a connection.
enum Woken {
    ClientRead(io::Result<usize>),
    ServerRead(io::Result<usize>),
    ClientReleased,
    ServerReleased,
}

/// Applies the engine's verdict on one message: reports the fault, waits if a
/// delay was asked for, forwards the message, or the part of it that the verdict
/// allows.
async fn deliver(
    step: Step,
    raw: &[u8],
    out: &mut OwnedWriteHalf,
    events: &EventSink,
    stats: &mut ConnectionStats,
) -> io::Result<Delivered> {
    if let Some(fault) = step.fault {
        stats.faults += 1;
        // Before the fault takes effect, so a cut is still seen.
        events.emit(Event::Fault(fault));
    }
    if let Some(wait) = step.delay {
        // Both directions are served by this one task, so nothing else moves
        // while it waits. That is the documented behaviour of a delay.
        tokio::time::sleep(wait).await;
    }
    if step.swallowed {
        stats.swallowed_frames += 1;
    }
    if step.forward {
        out.write_all(raw).await?;
    } else if let Some(part) = step.part {
        out.write_all(&raw[..part]).await?;
    }
    if step.cut {
        stats.cut = true;
    }
    Ok(Delivered {
        forwarded: step.forward,
        cut: step.cut,
    })
}

async fn serve_connection(
    client: TcpStream,
    settings: Settings,
    connection: u64,
) -> Result<ConnectionStats, ProxyError> {
    let max_frame_len = settings.max_frame_len;
    let events = settings.events;
    let mut session = Session::new(
        settings.rules,
        Rng::for_connection(settings.seed, connection),
        connection,
    );
    let server = TcpStream::connect(&settings.upstream)
        .await
        .map_err(ProxyError::Connect)?;
    // Frames are small and latency matters more than throughput in tests.
    client.set_nodelay(true).map_err(ProxyError::Io)?;
    server.set_nodelay(true).map_err(ProxyError::Io)?;

    let (mut client_rx, mut client_tx) = client.into_split();
    let (mut server_rx, mut server_tx) = server.into_split();
    let mut frontend = FrontendDecoder::new().with_max_frame_len(max_frame_len);
    let mut backend = BackendDecoder::new().with_max_frame_len(max_frame_len);
    let mut client_buf = vec![0u8; 16 * 1024];
    let mut server_buf = vec![0u8; 16 * 1024];
    let mut client_open = true;
    let mut stats = ConnectionStats::default();

    let mut client_held: Option<Held<FrontendMessage>> = None;
    let mut server_held: Option<Held<BackendMessage>> = None;

    // One task serves both directions, so the rules see the whole conversation
    // in order without locking. `read` and `released` are cancel safe; every
    // write and every delay that holds both directions happens outside the
    // futures being raced. A direction with a held message is not read, and its
    // decoder keeps what had arrived behind that message.
    // A rule that cuts the connection leaves the loop with `stats.cut` set.
    'serve: loop {
        let woken = tokio::select! {
            read = client_rx.read(&mut client_buf), if client_open && client_held.is_none() => {
                Woken::ClientRead(read)
            }
            read = server_rx.read(&mut server_buf), if server_held.is_none() => {
                Woken::ServerRead(read)
            }
            () = released(&client_held) => Woken::ClientReleased,
            () = released(&server_held) => Woken::ServerReleased,
        };
        let from_client = matches!(woken, Woken::ClientRead(_) | Woken::ClientReleased);
        match woken {
            Woken::ClientRead(read) => {
                let n = match read {
                    Ok(n) => n,
                    Err(e) if is_disconnect(&e) => 0,
                    Err(e) => return Err(ProxyError::Io(e)),
                };
                if n == 0 {
                    client_open = false;
                    frontend.finish().map_err(|error| ProxyError::Frame {
                        direction: Direction::Frontend,
                        error,
                    })?;
                    let _ = server_tx.shutdown().await;
                    continue;
                }
                frontend.push(&client_buf[..n]);
            }
            Woken::ServerRead(read) => {
                let n = match read {
                    Ok(n) => n,
                    Err(e) if is_disconnect(&e) => 0,
                    Err(e) => return Err(ProxyError::Io(e)),
                };
                if n == 0 {
                    // The server is gone, so nothing more can be delivered
                    // either way: end the connection and close the client
                    // socket instead of waiting for the client to hang up.
                    backend.finish().map_err(|error| ProxyError::Frame {
                        direction: Direction::Backend,
                        error,
                    })?;
                    let _ = client_tx.shutdown().await;
                    break;
                }
                backend.push(&server_buf[..n]);
            }
            Woken::ClientReleased => {
                if let Some(held) = client_held.take() {
                    if let Err(e) = server_tx.write_all(held.message.raw()).await {
                        return io_error(e).map(|()| stats);
                    }
                    stats.frontend_frames += 1;
                }
            }
            Woken::ServerReleased => {
                if let Some(held) = server_held.take() {
                    if let Err(e) = client_tx.write_all(held.message.raw()).await {
                        return io_error(e).map(|()| stats);
                    }
                    stats.backend_frames += 1;
                }
            }
        }

        // Every complete frame of the direction that moved, up to one that is
        // held back.
        if from_client {
            loop {
                let frame = frontend.next_frame().map_err(|error| ProxyError::Frame {
                    direction: Direction::Frontend,
                    error,
                })?;
                let Some(frame) = frame else { break };
                let message = match frame {
                    FrontendFrame::Startup(s) => {
                        let written = if matches!(
                            s.kind(),
                            StartupKind::SslRequest | StartupKind::GssEncRequest
                        ) {
                            stats.declined_encryption_requests += 1;
                            client_tx.write_all(b"N").await
                        } else {
                            stats.frontend_frames += 1;
                            server_tx.write_all(s.raw()).await
                        };
                        if let Err(e) = written {
                            return io_error(e).map(|()| stats);
                        }
                        continue;
                    }
                    FrontendFrame::Message(message) => message,
                };
                let mut step = session.frontend(&message);
                if let Some(until) = hold_until(&mut step, &events, &mut stats) {
                    client_held = Some(Held { message, until });
                    break;
                }
                match deliver(step, message.raw(), &mut server_tx, &events, &mut stats).await {
                    Ok(done) => {
                        if done.forwarded {
                            stats.frontend_frames += 1;
                        }
                        if done.cut {
                            break 'serve;
                        }
                    }
                    Err(e) => return io_error(e).map(|()| stats),
                }
            }
        } else {
            loop {
                let frame = backend.next_frame().map_err(|error| ProxyError::Frame {
                    direction: Direction::Backend,
                    error,
                })?;
                let Some(message) = frame else { break };
                let mut step = session.backend(&message);
                if let Some(until) = hold_until(&mut step, &events, &mut stats) {
                    server_held = Some(Held { message, until });
                    break;
                }
                match deliver(step, message.raw(), &mut client_tx, &events, &mut stats).await {
                    Ok(done) => {
                        if done.forwarded {
                            stats.backend_frames += 1;
                        }
                        if done.cut {
                            break 'serve;
                        }
                    }
                    Err(e) => return io_error(e).map(|()| stats),
                }
            }
        }
    }
    if stats.cut {
        close_in_order(client_rx, client_tx);
        close_in_order(server_rx, server_tx);
    }
    Ok(stats)
}

#[cfg(test)]
mod tests;
