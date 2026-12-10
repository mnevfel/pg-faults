//! The proxy: accepts clients, connects each to the upstream server and
//! forwards the stream in both directions, one decoded frame at a time.
//!
//! Every complete frame is decoded and, unless a rule says otherwise,
//! forwarded byte for byte. `SSLRequest` and `GSSENCRequest` are answered with
//! `N` and never reach the server (this proxy speaks plain TCP only).
//!
//! Both directions of a connection are served by one task. A rule therefore
//! sees the whole conversation in order, with no locking, and a delay holds up
//! both directions (see [`Action::Delay`](crate::Action::Delay)).

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use crate::event::{Event, EventSink};
use crate::frame::{
    BackendDecoder, DEFAULT_MAX_FRAME_LEN, FrameError, FrontendDecoder, FrontendFrame, StartupKind,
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

    /// Serves connections until accepting fails.
    ///
    /// Each connection runs in its own task. How each one ended is reported
    /// as an [`Event::Closed`]; without a handler or channel it is discarded.
    pub async fn run(self) -> io::Result<()> {
        loop {
            let (client, peer) = self.listener.accept().await?;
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

/// What happened when a message was dealt with.
struct Delivered {
    /// The message was written to the other side.
    forwarded: bool,
    /// The connection must be closed now.
    cut: bool,
}

/// Applies the engine's verdict on one message: reports the fault, waits if a
/// delay was asked for, forwards the message unless it was dropped.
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

    // One task serves both directions, so the rules see the whole conversation
    // in order without locking. `read` is cancel safe; every write and every
    // delay happens in the branch body, outside the futures being raced.
    // Returning drops both sockets, which is how a rule cuts a connection.
    loop {
        tokio::select! {
            read = client_rx.read(&mut client_buf), if client_open => {
                let n = match read {
                    Ok(n) => n,
                    Err(e) if is_disconnect(&e) => 0,
                    Err(e) => return Err(ProxyError::Io(e)),
                };
                if n == 0 {
                    client_open = false;
                    frontend
                        .finish()
                        .map_err(|error| ProxyError::Frame { direction: Direction::Frontend, error })?;
                    let _ = server_tx.shutdown().await;
                    continue;
                }
                frontend.push(&client_buf[..n]);
                loop {
                    let frame = frontend
                        .next_frame()
                        .map_err(|error| ProxyError::Frame { direction: Direction::Frontend, error })?;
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
                    let step = session.frontend(&message);
                    match deliver(step, message.raw(), &mut server_tx, &events, &mut stats).await {
                        Ok(done) => {
                            if done.forwarded {
                                stats.frontend_frames += 1;
                            }
                            if done.cut {
                                return Ok(stats);
                            }
                        }
                        Err(e) => return io_error(e).map(|()| stats),
                    }
                }
            }
            read = server_rx.read(&mut server_buf) => {
                let n = match read {
                    Ok(n) => n,
                    Err(e) if is_disconnect(&e) => 0,
                    Err(e) => return Err(ProxyError::Io(e)),
                };
                if n == 0 {
                    // The server is gone, so nothing more can be delivered
                    // either way: end the connection and close the client
                    // socket instead of waiting for the client to hang up.
                    backend
                        .finish()
                        .map_err(|error| ProxyError::Frame { direction: Direction::Backend, error })?;
                    let _ = client_tx.shutdown().await;
                    break;
                }
                backend.push(&server_buf[..n]);
                loop {
                    let frame = backend
                        .next_frame()
                        .map_err(|error| ProxyError::Frame { direction: Direction::Backend, error })?;
                    let Some(frame) = frame else { break };
                    let step = session.backend(&frame);
                    match deliver(step, frame.raw(), &mut client_tx, &events, &mut stats).await {
                        Ok(done) => {
                            if done.forwarded {
                                stats.backend_frames += 1;
                            }
                            if done.cut {
                                return Ok(stats);
                            }
                        }
                        Err(e) => return io_error(e).map(|()| stats),
                    }
                }
            }
        }
    }
    Ok(stats)
}
