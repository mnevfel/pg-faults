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
use pg_faults::{Action, CommitReply, CommitWatcher, Matcher, Proxy, Rule, encode_message};
use std::time::{Duration, Instant};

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

async fn connected(t: &Target) -> (Client, ProxyTask) {
    connected_with(t, Vec::new()).await
}

type ProxyTask = tokio::task::JoinHandle<Result<pg_faults::ConnectionStats, pg_faults::ProxyError>>;

async fn connected_with(t: &Target, rules: Vec<Rule>) -> (Client, ProxyTask) {
    let proxy = Proxy::bind("127.0.0.1:0", t.host_port.clone())
        .await
        .unwrap()
        .with_rules(rules);
    let addr = proxy.local_addr().unwrap();
    let task = tokio::spawn(async move { proxy.accept_one().await });
    let mut client = Client::connect(addr).await;
    client.expect_ssl_declined().await;
    client.send(&startup(&t.user, &t.database)).await;
    let hello = client.read_until_ready().await;
    assert_trust_login(&hello);
    (client, task)
}

fn assert_trust_login(hello: &[pg_faults::BackendMessage]) {
    let auth = &hello[0];
    assert_eq!(auth.kind(), BackendKind::Authentication);
    assert_eq!(
        auth.body()[..4],
        0u32.to_be_bytes(),
        "the server asked for authentication; this test needs a trust-authenticated user"
    );
}

/// A client that talks to the server directly, past the proxy: the witness
/// that says what the server did.
async fn direct(t: &Target) -> Client {
    let addr = tokio::net::lookup_host(&t.host_port)
        .await
        .unwrap()
        .next()
        .expect("the server address resolves");
    let mut client = Client::connect(addr).await;
    client.send(&startup(&t.user, &t.database)).await;
    assert_trust_login(&client.read_until_ready().await);
    client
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

/// The SQLSTATE of an `ErrorResponse`, if the reply holds one.
fn sqlstate(frames: &[pg_faults::BackendMessage]) -> Option<String> {
    let error = frames
        .iter()
        .find(|m| m.kind() == BackendKind::ErrorResponse)?;
    let mut body = error.body();
    while let Some((&field, rest)) = body.split_first() {
        if field == 0 {
            break;
        }
        let end = rest.iter().position(|b| *b == 0)?;
        if field == b'C' {
            return Some(String::from_utf8_lossy(&rest[..end]).into_owned());
        }
        body = &rest[end + 1..];
    }
    None
}

/// A table name no other test, and no other run against the same database at
/// the same time, uses.
fn table_name(test: &str) -> String {
    format!("pg_faults_{test}_{}", std::process::id())
}

/// Creates a table with a primary key; the key makes a second insert of the
/// same id wait for, and then collide with, an earlier transaction.
async fn fresh_table(witness: &mut Client, name: &str) {
    run(witness, &format!("DROP TABLE IF EXISTS {name}")).await;
    let created = run(
        witness,
        &format!("CREATE TABLE {name} (id int PRIMARY KEY)"),
    )
    .await;
    assert_eq!(sqlstate(&created), None);
}

/// Inserts id 1 on the witness connection and reports the SQLSTATE of the
/// failure, if any. If a transaction that inserted id 1 is still open this
/// waits for it; 23505 means one of them committed.
async fn insert_one(witness: &mut Client, table: &str) -> Option<String> {
    sqlstate(&run(witness, &format!("INSERT INTO {table} VALUES (1)")).await)
}

#[tokio::test]
async fn a_lost_commit_reply_leaves_the_transaction_committed() {
    let t = target_or_skip!();
    let table = &table_name("lost_reply");
    let mut witness = direct(&t).await;
    fresh_table(&mut witness, table).await;

    let (mut client, proxy) = connected_with(&t, vec![Rule::drop_commit_reply()]).await;
    run(&mut client, "BEGIN").await;
    run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    client.send(&query("COMMIT")).await;
    // The client gets no answer at all, only a dead connection.
    assert!(client.read_to_cut().await.is_empty());
    let stats = proxy.await.unwrap().expect("a cut is not an error");
    assert!(stats.cut);
    assert_eq!(stats.swallowed_frames, 2);

    // The server committed: inserting the same key again is a duplicate.
    assert_eq!(
        insert_one(&mut witness, table).await.as_deref(),
        Some("23505")
    );
    run(&mut witness, &format!("DROP TABLE {table}")).await;
}

#[tokio::test]
async fn a_lost_commit_reply_in_the_extended_protocol_leaves_the_transaction_committed() {
    let t = target_or_skip!();
    let table = &table_name("lost_reply_ext");
    let mut witness = direct(&t).await;
    fresh_table(&mut witness, table).await;

    let (mut client, proxy) = connected_with(&t, vec![Rule::drop_commit_reply()]).await;
    run(&mut client, "BEGIN").await;
    run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    let mut batch = Vec::new();
    batch.extend_from_slice(&parse("COMMIT"));
    batch.extend_from_slice(&bind());
    batch.extend_from_slice(&execute());
    batch.extend_from_slice(&sync());
    client.send(&batch).await;
    // ParseComplete and BindComplete are delivered, nothing after them.
    let got = client.read_to_cut().await;
    assert_eq!(
        got,
        [encode_message(b'1', &[]), encode_message(b'2', &[])].concat()
    );
    assert!(proxy.await.unwrap().unwrap().cut);

    assert_eq!(
        insert_one(&mut witness, table).await.as_deref(),
        Some("23505")
    );
    run(&mut witness, &format!("DROP TABLE {table}")).await;
}

#[tokio::test]
async fn a_commit_cut_before_it_is_sent_is_rolled_back() {
    let t = target_or_skip!();
    let table = &table_name("cut_before");
    let mut witness = direct(&t).await;
    fresh_table(&mut witness, table).await;

    let rule = Rule::new(Matcher::commit_request(), Action::CutBefore).unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    run(&mut client, "BEGIN").await;
    run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    client.send(&query("COMMIT")).await;
    assert!(client.read_to_cut().await.is_empty());
    assert!(proxy.await.unwrap().unwrap().cut);

    // The insert of the cut transaction holds the key until the server notices
    // the dead connection and rolls it back; then this insert goes through.
    assert_eq!(insert_one(&mut witness, table).await, None);
    run(&mut witness, &format!("DROP TABLE {table}")).await;
}

#[tokio::test]
async fn a_delayed_query_still_completes_and_takes_the_time() {
    let t = target_or_skip!();
    let delay = Duration::from_millis(250);
    let rule = Rule::new(
        Matcher::frontend(pg_faults::message::FrontendKind::Query).nth(2),
        Action::delay(delay),
    )
    .unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;

    let started = Instant::now();
    run(&mut client, "SELECT 1").await;
    assert!(
        started.elapsed() < delay,
        "the first query was not the delayed one"
    );
    let started = Instant::now();
    let frames = run(&mut client, "SELECT 2").await;
    assert!(started.elapsed() >= delay);
    assert_eq!(frames[2].command_tag(), Some("SELECT 1"));

    client.send(&terminate()).await;
    let stats = proxy.await.unwrap().expect("clean end");
    assert_eq!(stats.faults, 1);
    assert!(!stats.cut);
}
