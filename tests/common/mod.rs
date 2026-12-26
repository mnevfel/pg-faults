//! Helpers shared by the integration tests: a raw protocol client built on the
//! crate's own decoder, and request builders.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use pg_faults::message::{BackendKind, FrontendKind};
use pg_faults::{
    BackendDecoder, BackendMessage, FrontendDecoder, FrontendFrame, StartupKind, encode_message,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// Every async step of a test is bounded, so a bug fails instead of hanging.
pub const STEP: Duration = Duration::from_secs(10);

pub fn untyped(code: u32, rest: &[u8]) -> Vec<u8> {
    let mut v = ((8 + rest.len()) as u32).to_be_bytes().to_vec();
    v.extend_from_slice(&code.to_be_bytes());
    v.extend_from_slice(rest);
    v
}

pub fn ssl_request() -> Vec<u8> {
    untyped(80_877_103, &[])
}

pub fn startup(user: &str, database: &str) -> Vec<u8> {
    let mut rest = Vec::new();
    for (k, v) in [("user", user), ("database", database)] {
        rest.extend_from_slice(k.as_bytes());
        rest.push(0);
        rest.extend_from_slice(v.as_bytes());
        rest.push(0);
    }
    rest.push(0);
    untyped(3 << 16, &rest)
}

pub fn query(sql: &str) -> Bytes {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    encode_message(b'Q', &body)
}

pub fn terminate() -> Bytes {
    encode_message(b'X', &[])
}

pub struct Client {
    pub stream: TcpStream,
    decoder: BackendDecoder,
}

impl Client {
    pub async fn connect(addr: std::net::SocketAddr) -> Self {
        let stream = tokio::time::timeout(STEP, TcpStream::connect(addr))
            .await
            .expect("connect timed out")
            .expect("connect");
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            decoder: BackendDecoder::new(),
        }
    }

    pub async fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.expect("send");
    }

    /// Sends an SSLRequest and checks the proxy declines it with a bare `N`.
    pub async fn expect_ssl_declined(&mut self) {
        self.send(&ssl_request()).await;
        let mut answer = [0u8; 1];
        tokio::time::timeout(STEP, self.stream.read_exact(&mut answer))
            .await
            .expect("no answer to SSLRequest")
            .expect("read");
        assert_eq!(answer, *b"N");
    }

    /// Reads backend frames up to and including the next `ReadyForQuery`.
    pub async fn read_until_ready(&mut self) -> Vec<BackendMessage> {
        tokio::time::timeout(STEP, async {
            let mut frames = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                while let Some(m) = self.decoder.next_frame().expect("valid backend stream") {
                    let done = m.kind() == BackendKind::ReadyForQuery;
                    frames.push(m);
                    if done {
                        return frames;
                    }
                }
                let n = self.stream.read(&mut buf).await.expect("read");
                assert!(
                    n > 0,
                    "connection closed before ReadyForQuery; got {} frames",
                    frames.len()
                );
                self.decoder.push(&buf[..n]);
            }
        })
        .await
        .expect("timed out waiting for ReadyForQuery")
    }
}

/// Extended-protocol builders (unnamed statement and portal, no parameters).
pub fn parse(sql: &str) -> Bytes {
    let mut body = vec![0];
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&[0, 0, 0]);
    encode_message(b'P', &body)
}

pub fn bind() -> Bytes {
    encode_message(b'B', &[0; 8])
}

pub fn execute() -> Bytes {
    encode_message(b'E', &[0; 5])
}

pub fn sync() -> Bytes {
    encode_message(b'S', &[])
}

/// Parse of a named statement, without parameters.
pub fn parse_named(name: &str, sql: &str) -> Bytes {
    let mut body = name.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&[0, 0, 0]);
    encode_message(b'P', &body)
}

/// Bind of `portal` to `statement`, without parameters.
pub fn bind_portal(portal: &str, statement: &str) -> Bytes {
    let mut body = Vec::new();
    for name in [portal, statement] {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
    }
    body.extend_from_slice(&[0; 6]);
    encode_message(b'B', &body)
}

/// Execute of `portal`, without a row limit.
pub fn execute_portal(portal: &str) -> Bytes {
    let mut body = portal.as_bytes().to_vec();
    body.extend_from_slice(&[0; 5]);
    encode_message(b'E', &body)
}

/// Close of a statement (`b'S'`) or a portal (`b'P'`).
pub fn close(what: u8, name: &str) -> Bytes {
    let mut body = vec![what];
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    encode_message(b'C', &body)
}

/// Bind and Execute on the unnamed portal, then Sync.
pub fn run_prepared(statement: &str) -> Vec<u8> {
    [bind_portal("", statement), execute_portal(""), sync()].concat()
}

impl Client {
    /// Reads until the connection ends and returns every byte that arrived.
    /// A reset counts as an end, as a plain close does.
    pub async fn read_to_cut(&mut self) -> Vec<u8> {
        tokio::time::timeout(STEP, async {
            let mut all = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match self.stream.read(&mut buf).await {
                    Ok(0) | Err(_) => return all,
                    Ok(n) => all.extend_from_slice(&buf[..n]),
                }
            }
        })
        .await
        .expect("the connection was not cut")
    }
}

/// What the scripted server saw, with the time it saw it.
pub type Log = Arc<Mutex<Vec<(String, Instant)>>>;

pub fn labels(log: &Log) -> Vec<String> {
    log.lock().unwrap().iter().map(|(l, _)| l.clone()).collect()
}

pub fn time_of(log: &Log, label: &str) -> Instant {
    log.lock()
        .unwrap()
        .iter()
        .find(|(l, _)| l == label)
        .unwrap_or_else(|| panic!("the server never saw {label}"))
        .1
}

/// A server that speaks just enough protocol. It answers the startup message
/// with AuthenticationOk, BackendKeyData and ReadyForQuery. A `Query` gets a
/// CommandComplete (tag COMMIT for the text COMMIT, SELECT 1 otherwise) and
/// ReadyForQuery. In the extended protocol Parse, Bind, Execute and Sync get
/// ParseComplete, BindComplete, a CommandComplete with the same rule and
/// ReadyForQuery. Terminate ends it. Every frame it sees is logged as
/// `Query:<sql>`, `Parse:<sql>`, `Bind`, ... with a time stamp, and the log is
/// shared so a test can read it while the server runs.
pub async fn scripted_server() -> (String, Log, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let log: Log = Arc::default();
    let seen = log.clone();
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut decoder = FrontendDecoder::new();
        let mut buf = [0u8; 4096];
        let mut parsed = String::new();
        let note = |label: String| seen.lock().unwrap().push((label, Instant::now()));
        let tag_for = |sql: &str| -> &'static [u8] {
            if sql == "COMMIT" {
                b"COMMIT\0"
            } else {
                b"SELECT 1\0"
            }
        };
        loop {
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                note("eof".to_string());
                return;
            }
            decoder.push(&buf[..n]);
            while let Some(frame) = decoder.next_frame().unwrap() {
                let mut out = Vec::new();
                match frame {
                    FrontendFrame::Startup(s) => {
                        assert!(matches!(s.kind(), StartupKind::Startup { .. }));
                        note("startup".to_string());
                        out.extend_from_slice(&encode_message(b'R', &0u32.to_be_bytes()));
                        out.extend_from_slice(&encode_message(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
                        out.extend_from_slice(&encode_message(b'Z', b"I"));
                    }
                    FrontendFrame::Message(m) => match m.kind() {
                        FrontendKind::Query => {
                            let sql = m.query_sql().unwrap().to_string();
                            note(format!("Query:{sql}"));
                            out.extend_from_slice(&encode_message(b'C', tag_for(&sql)));
                            out.extend_from_slice(&encode_message(b'Z', b"I"));
                        }
                        FrontendKind::Parse => {
                            parsed = m.parse_sql().unwrap().1.to_string();
                            note(format!("Parse:{parsed}"));
                            out.extend_from_slice(&encode_message(b'1', &[]));
                        }
                        FrontendKind::Bind => {
                            note("Bind".to_string());
                            out.extend_from_slice(&encode_message(b'2', &[]));
                        }
                        FrontendKind::Execute => {
                            note("Execute".to_string());
                            out.extend_from_slice(&encode_message(b'C', tag_for(&parsed)));
                        }
                        FrontendKind::Sync => {
                            note("Sync".to_string());
                            out.extend_from_slice(&encode_message(b'Z', b"I"));
                        }
                        FrontendKind::Terminate => {
                            note("Terminate".to_string());
                            return;
                        }
                        other => note(format!("{other:?}")),
                    },
                }
                // The client may be gone by now, which is what some tests want.
                let _ = sock.write_all(&out).await;
            }
        }
    });
    (addr, log, task)
}
