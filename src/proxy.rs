//! The proxy: accepts clients, connects each to the upstream server and
//! forwards the stream in both directions, one decoded frame at a time.
//!
//! Today it is a pass-through. Frames are decoded so that later rules can act
//! on them, but every complete frame is forwarded byte for byte, except
//! `SSLRequest` and `GSSENCRequest`, which are answered with `N` and never
//! reach the server (this proxy speaks plain TCP only).

use std::fmt;
use std::io;
use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};

use crate::frame::{
    BackendDecoder, DEFAULT_MAX_FRAME_LEN, FrameError, FrontendDecoder, FrontendFrame, StartupKind,
};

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
}

/// A listening proxy in front of one upstream server.
#[derive(Debug)]
pub struct Proxy {
    listener: TcpListener,
    upstream: String,
    max_frame_len: usize,
}

impl Proxy {
    /// Listens on `listen` and forwards to `upstream` (`host:port`).
    ///
    /// The upstream address is resolved for each connection, not here.
    pub async fn bind(listen: impl ToSocketAddrs, upstream: impl Into<String>) -> io::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind(listen).await?,
            upstream: upstream.into(),
            max_frame_len: DEFAULT_MAX_FRAME_LEN,
        })
    }

    /// Sets the limit for the length field of a frame, in both directions.
    pub fn with_max_frame_len(mut self, max: usize) -> Self {
        self.max_frame_len = max;
        self
    }

    /// The address the proxy listens on (useful after binding port 0).
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serves one connection and returns what it carried.
    pub async fn accept_one(&self) -> Result<ConnectionStats, ProxyError> {
        let (client, _) = self.listener.accept().await.map_err(ProxyError::Io)?;
        serve_connection(client, &self.upstream, self.max_frame_len).await
    }

    /// Serves connections until accepting fails.
    ///
    /// Each connection runs in its own task; the outcome of a connection is
    /// not reported yet (use [`accept_one`](Self::accept_one) to see it).
    pub async fn run(self) -> io::Result<()> {
        loop {
            let (client, _) = self.listener.accept().await?;
            let upstream = self.upstream.clone();
            let max = self.max_frame_len;
            tokio::spawn(async move {
                let _ = serve_connection(client, &upstream, max).await;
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

async fn serve_connection(
    client: TcpStream,
    upstream: &str,
    max_frame_len: usize,
) -> Result<ConnectionStats, ProxyError> {
    let server = TcpStream::connect(upstream)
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

    // One task serves both directions, so a later rule can see the whole
    // conversation in order without locking. `read` is cancel safe; every
    // write happens in the branch body, outside the futures being raced.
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
                    let decline = matches!(
                        &frame,
                        FrontendFrame::Startup(s)
                            if matches!(s.kind(), StartupKind::SslRequest | StartupKind::GssEncRequest)
                    );
                    let written = if decline {
                        stats.declined_encryption_requests += 1;
                        client_tx.write_all(b"N").await
                    } else {
                        stats.frontend_frames += 1;
                        server_tx.write_all(frame.raw()).await
                    };
                    if let Err(e) = written {
                        return io_error(e).map(|()| stats);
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
                    stats.backend_frames += 1;
                    if let Err(e) = client_tx.write_all(frame.raw()).await {
                        return io_error(e).map(|()| stats);
                    }
                }
            }
        }
    }
    Ok(stats)
}
