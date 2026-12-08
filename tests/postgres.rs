//! The proxy in front of a real PostgreSQL server.
//!
//! These tests run only when `PG_FAULTS_TEST_URL` is set, for example
//! `postgres://postgres@127.0.0.1:5432/postgres`. Without it each test prints a
//! note and returns, so `cargo test` stays green on a machine without a
//! database. The server must accept the user without a password (`trust`):
//! the client here speaks only the trust-authentication path.

mod common;

use common::*;
use pg_faults::message::{BackendKind, TransactionStatus};
use pg_faults::{CommitReply, CommitWatcher, Proxy, encode_message};

struct Target {
    host_port: String,
    user: String,
    database: String,
}

/// Reads `postgres://user[:password]@host[:port]/database`; the password is ignored.
fn target() -> Option<Target> {
    let url = std::env::var("PG_FAULTS_TEST_URL").ok()?;
    let rest = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"))
        .expect("PG_FAULTS_TEST_URL must start with postgres://");
    let (auth, rest) = rest
        .split_once('@')
        .expect("PG_FAULTS_TEST_URL needs user@host");
    let (host_port, database) = rest
        .split_once('/')
        .expect("PG_FAULTS_TEST_URL needs /database");
    let user = auth.split(':').next().unwrap().to_string();
    let host_port = if host_port.contains(':') {
        host_port.to_string()
    } else {
        format!("{host_port}:5432")
    };
    Some(Target {
        host_port,
        user,
        database: database.to_string(),
    })
}

macro_rules! target_or_skip {
    () => {
        match target() {
            Some(t) => t,
            None => {
                eprintln!("skipped: PG_FAULTS_TEST_URL is not set");
                return;
            }
        }
    };
}

async fn connected(
    t: &Target,
) -> (
    Client,
    tokio::task::JoinHandle<Result<pg_faults::ConnectionStats, pg_faults::ProxyError>>,
) {
    let proxy = Proxy::bind("127.0.0.1:0", t.host_port.clone())
        .await
        .unwrap();
    let addr = proxy.local_addr().unwrap();
    let task = tokio::spawn(async move { proxy.accept_one().await });
    let mut client = Client::connect(addr).await;
    client.expect_ssl_declined().await;
    client.send(&startup(&t.user, &t.database)).await;
    let hello = client.read_until_ready().await;
    let auth = &hello[0];
    assert_eq!(auth.kind(), BackendKind::Authentication);
    assert_eq!(
        auth.body()[..4],
        0u32.to_be_bytes(),
        "the server asked for authentication; this test needs a trust-authenticated user"
    );
    (client, task)
}

async fn run(client: &mut Client, sql: &str) -> Vec<pg_faults::BackendMessage> {
    client.send(&query(sql)).await;
    client.read_until_ready().await
}

fn last_status(frames: &[pg_faults::BackendMessage]) -> Option<TransactionStatus> {
    frames.last().and_then(|m| m.transaction_status())
}

#[tokio::test]
async fn select_through_the_proxy() {
    let t = target_or_skip!();
    let (mut client, proxy) = connected(&t).await;

    let frames = run(&mut client, "SELECT 1 AS one").await;
    let kinds: Vec<_> = frames.iter().map(|m| m.kind()).collect();
    assert_eq!(
        kinds,
        [
            BackendKind::RowDescription,
            BackendKind::DataRow,
            BackendKind::CommandComplete,
            BackendKind::ReadyForQuery
        ]
    );
    assert!(frames[1].body().ends_with(b"1"));
    assert_eq!(frames[2].command_tag(), Some("SELECT 1"));
    assert_eq!(last_status(&frames), Some(TransactionStatus::Idle));

    client.send(&terminate()).await;
    let stats = proxy.await.unwrap().expect("clean end");
    assert_eq!(stats.declined_encryption_requests, 1);
    assert_eq!(stats.frontend_frames, 3); // startup, Query, Terminate
}

#[tokio::test]
async fn commit_reply_is_recognised_on_the_real_wire() {
    let t = target_or_skip!();
    let (mut client, proxy) = connected(&t).await;

    let begin = run(&mut client, "BEGIN").await;
    assert_eq!(last_status(&begin), Some(TransactionStatus::InTransaction));

    let mut watcher = CommitWatcher::new();
    let commit = run(&mut client, "COMMIT").await;
    let marks: Vec<_> = commit.iter().map(|m| watcher.observe(m)).collect();
    assert_eq!(
        marks,
        [
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery)
        ]
    );
    assert_eq!(last_status(&commit), Some(TransactionStatus::Idle));

    client.send(&terminate()).await;
    proxy.await.unwrap().expect("clean end");
}

#[tokio::test]
async fn commit_in_a_failed_transaction_is_a_rollback_reply() {
    let t = target_or_skip!();
    let (mut client, proxy) = connected(&t).await;

    run(&mut client, "BEGIN").await;
    let failed = run(&mut client, "SELECT 1/0").await;
    assert_eq!(failed[0].kind(), BackendKind::ErrorResponse);
    assert_eq!(last_status(&failed), Some(TransactionStatus::Failed));

    let mut watcher = CommitWatcher::new();
    let commit = run(&mut client, "COMMIT").await;
    assert_eq!(commit[0].command_tag(), Some("ROLLBACK"));
    assert!(commit.iter().all(|m| watcher.observe(m).is_none()));

    client.send(&terminate()).await;
    proxy.await.unwrap().expect("clean end");
}

#[tokio::test]
async fn commit_reply_in_the_extended_protocol() {
    let t = target_or_skip!();
    let (mut client, proxy) = connected(&t).await;
    run(&mut client, "BEGIN").await;

    // Parse "", COMMIT; Bind; Execute; Sync.
    let mut batch = Vec::new();
    batch.extend_from_slice(&encode_message(b'P', b"\0COMMIT\0\0\0"));
    batch.extend_from_slice(&encode_message(b'B', &[0; 8]));
    batch.extend_from_slice(&encode_message(b'E', &[0; 5]));
    batch.extend_from_slice(&encode_message(b'S', &[]));
    client.send(&batch).await;

    let mut watcher = CommitWatcher::new();
    let frames = client.read_until_ready().await;
    let marks: Vec<_> = frames.iter().filter_map(|m| watcher.observe(m)).collect();
    assert_eq!(
        marks,
        [CommitReply::CommandComplete, CommitReply::ReadyForQuery]
    );

    client.send(&terminate()).await;
    proxy.await.unwrap().expect("clean end");
}
