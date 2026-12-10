//! Helpers shared by the integration tests: a raw protocol client built on the
//! crate's own decoder, and request builders.
#![allow(dead_code)]

use std::time::Duration;

use bytes::Bytes;
use pg_faults::message::BackendKind;
use pg_faults::{BackendDecoder, BackendMessage, encode_message};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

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
