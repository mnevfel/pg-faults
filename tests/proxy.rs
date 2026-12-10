//! The proxy against a scripted in-process server. Needs no database.

mod common;

use common::*;
use pg_faults::message::{BackendKind, TransactionStatus};
use pg_faults::{
    CommitReply, CommitWatcher, ConnectionStats, Direction, FrameError, FrontendDecoder,
    FrontendFrame, Proxy, ProxyError, StartupKind, encode_message,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// A server that speaks just enough protocol: it answers the startup message
/// with AuthenticationOk, BackendKeyData and ReadyForQuery, answers every
/// `Query` with a CommandComplete (tag COMMIT for the text COMMIT, SELECT 1
/// otherwise) and ReadyForQuery, and closes on Terminate. It returns the raw
/// bytes it received and a description of the frames it saw.
async fn scripted_server() -> (String, JoinHandle<(Vec<u8>, Vec<String>)>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut decoder = FrontendDecoder::new();
        let mut raw = Vec::new();
        let mut seen = Vec::new();
        let mut buf = [0u8; 4096];
        'conn: loop {
            let n = sock.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            decoder.push(&buf[..n]);
            while let Some(frame) = decoder.next_frame().unwrap() {
                match frame {
                    FrontendFrame::Startup(s) => {
                        seen.push(match s.kind() {
                            StartupKind::Startup { .. } => "startup".to_string(),
                            other => format!("{other:?}"),
                        });
                        let mut out = Vec::new();
                        out.extend_from_slice(&encode_message(b'R', &0u32.to_be_bytes()));
                        out.extend_from_slice(&encode_message(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
                        out.extend_from_slice(&encode_message(b'Z', b"I"));
                        sock.write_all(&out).await.unwrap();
                    }
                    FrontendFrame::Message(m) => {
                        seen.push(format!("{:?}", m.kind()));
                        match m.query_sql() {
                            Some(sql) => {
                                let tag: &[u8] = if sql == "COMMIT" {
                                    b"COMMIT\0"
                                } else {
                                    b"SELECT 1\0"
                                };
                                let mut out = encode_message(b'C', tag).to_vec();
                                out.extend_from_slice(&encode_message(b'Z', b"I"));
                                sock.write_all(&out).await.unwrap();
                            }
                            None => {
                                if m.tag() == b'X' {
                                    break 'conn;
                                }
                            }
                        }
                    }
                }
            }
        }
        (raw, seen)
    });
    (addr, task)
}

async fn proxy_to(
    upstream: String,
) -> (
    std::net::SocketAddr,
    JoinHandle<Result<ConnectionStats, ProxyError>>,
) {
    proxy_with(upstream, None).await
}

async fn proxy_with(
    upstream: String,
    max_frame_len: Option<usize>,
) -> (
    std::net::SocketAddr,
    JoinHandle<Result<ConnectionStats, ProxyError>>,
) {
    let mut proxy = Proxy::bind("127.0.0.1:0", upstream).await.unwrap();
    if let Some(max) = max_frame_len {
        proxy = proxy.with_max_frame_len(max);
    }
    let addr = proxy.local_addr().unwrap();
    (addr, tokio::spawn(async move { proxy.accept_one().await }))
}

async fn joined<T>(task: JoinHandle<T>) -> T {
    tokio::time::timeout(STEP, task)
        .await
        .expect("task timed out")
        .expect("task panicked")
}

#[tokio::test]
async fn a_session_passes_through_and_ssl_is_declined() {
    let (upstream, server) = scripted_server().await;
    let (addr, proxy) = proxy_to(upstream).await;
    let mut client = Client::connect(addr).await;

    client.expect_ssl_declined().await;
    client.send(&startup("app", "app")).await;
    let hello = client.read_until_ready().await;
    let kinds: Vec<_> = hello.iter().map(|m| m.kind()).collect();
    assert_eq!(
        kinds,
        [
            BackendKind::Authentication,
            BackendKind::BackendKeyData,
            BackendKind::ReadyForQuery
        ]
    );

    client.send(&query("SELECT 1")).await;
    let reply = client.read_until_ready().await;
    assert_eq!(reply[0].command_tag(), Some("SELECT 1"));
    assert_eq!(reply[1].transaction_status(), Some(TransactionStatus::Idle));

    // The commit watcher sees the real reply to COMMIT through the proxy.
    client.send(&query("COMMIT")).await;
    let mut watcher = CommitWatcher::new();
    let replies: Vec<_> = client
        .read_until_ready()
        .await
        .iter()
        .map(|m| watcher.observe(m))
        .collect();
    assert_eq!(
        replies,
        [
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery)
        ]
    );

    client.send(&terminate()).await;
    let stats = joined(proxy).await.expect("clean end");
    assert_eq!(
        stats,
        ConnectionStats {
            frontend_frames: 4,
            backend_frames: 3 + 2 + 2,
            declined_encryption_requests: 1,
            ..ConnectionStats::default()
        }
    );

    let (raw, seen) = joined(server).await;
    // The server never saw the SSLRequest.
    assert_eq!(seen, ["startup", "Query", "Query", "Terminate"]);
    assert!(!raw.windows(4).any(|w| w == 80_877_103u32.to_be_bytes()));
}

#[tokio::test]
async fn bytes_reach_the_server_unchanged_even_when_the_client_writes_one_byte_at_a_time() {
    let (upstream, server) = scripted_server().await;
    let (addr, proxy) = proxy_to(upstream).await;
    let mut client = Client::connect(addr).await;

    let mut sent = Vec::new();
    sent.extend_from_slice(&startup("app", "app"));
    sent.extend_from_slice(&query("SELECT 1"));
    sent.extend_from_slice(&query("COMMIT"));
    sent.extend_from_slice(&terminate());
    for b in &sent {
        client.send(std::slice::from_ref(b)).await;
    }
    // Drain the replies so the server is never blocked, then wait for the end.
    client.read_until_ready().await;
    client.read_until_ready().await;
    client.read_until_ready().await;
    joined(proxy).await.expect("clean end");

    let (raw, _) = joined(server).await;
    assert_eq!(raw, sent);
}

#[tokio::test]
async fn an_oversize_frame_from_the_server_ends_the_connection_with_a_frame_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        // A DataRow header announcing 2000 bytes, over the limit of 1024.
        let mut header = vec![b'D'];
        header.extend_from_slice(&2000u32.to_be_bytes());
        sock.write_all(&header).await.unwrap();
        let mut sink = Vec::new();
        let _ = sock.read_to_end(&mut sink).await;
    });
    let (addr, proxy) = proxy_with(upstream, Some(1024)).await;
    let _client = Client::connect(addr).await;

    match joined(proxy).await {
        Err(ProxyError::Frame { direction, error }) => {
            assert_eq!(direction, Direction::Backend);
            assert_eq!(
                error,
                FrameError::FrameTooLarge {
                    len: 2000,
                    max: 1024
                }
            );
        }
        other => panic!("expected a frame error, got {other:?}"),
    }
    drop(_client);
    joined(server).await;
}

#[tokio::test]
async fn a_client_that_hangs_up_inside_a_frame_is_reported() {
    let (upstream, _server) = scripted_server().await;
    let (addr, proxy) = proxy_to(upstream).await;
    let mut client = Client::connect(addr).await;
    client.send(&startup("app", "app")[..3]).await;
    client.stream.shutdown().await.unwrap();

    match joined(proxy).await {
        Err(ProxyError::Frame { direction, error }) => {
            assert_eq!(direction, Direction::Frontend);
            assert_eq!(error, FrameError::Truncated { buffered: 3 });
        }
        other => panic!("expected a truncated frame, got {other:?}"),
    }
}

#[tokio::test]
async fn an_unreachable_upstream_is_a_connect_error() {
    // A port that was just free and is closed again.
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = probe.local_addr().unwrap().to_string();
    drop(probe);
    let (addr, proxy) = proxy_to(upstream).await;
    let _client = Client::connect(addr).await;
    assert!(matches!(joined(proxy).await, Err(ProxyError::Connect(_))));
}
