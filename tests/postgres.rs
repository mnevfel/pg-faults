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

#[derive(Clone)]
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
async fn a_commit_with_no_open_transaction_still_gets_the_commit_tag() {
    let t = target_or_skip!();
    let (mut client, proxy) = connected(&t).await;

    // Nothing was begun, so there is nothing to commit. The server warns and
    // answers with the same CommandComplete tag as for a real commit.
    let mut watcher = CommitWatcher::new();
    let commit = run(&mut client, "COMMIT").await;
    let kinds: Vec<_> = commit.iter().map(|m| m.kind()).collect();
    assert_eq!(
        kinds,
        [
            BackendKind::NoticeResponse,
            BackendKind::CommandComplete,
            BackendKind::ReadyForQuery
        ]
    );
    assert_eq!(field(&commit[0], b'S').as_deref(), Some("WARNING"));
    assert_eq!(field(&commit[0], b'C').as_deref(), Some("25P01"));
    assert_eq!(commit[1].command_tag(), Some("COMMIT"));
    let marks: Vec<_> = commit.iter().filter_map(|m| watcher.observe(m)).collect();
    assert_eq!(
        marks,
        [CommitReply::CommandComplete, CommitReply::ReadyForQuery]
    );
    assert_eq!(last_status(&commit), Some(TransactionStatus::Idle));

    client.send(&terminate()).await;
    proxy.await.unwrap().expect("clean end");
}

#[tokio::test]
async fn a_commit_rule_also_fires_on_a_commit_with_no_open_transaction() {
    let t = target_or_skip!();
    let (mut client, proxy) = connected_with(&t, vec![Rule::drop_commit_reply()]).await;

    client.send(&query("COMMIT")).await;
    // The WARNING comes before the CommandComplete and is delivered; the rule
    // swallows from the COMMIT tag on, although nothing was committed.
    let got = client.read_to_cut().await;
    let mut decoder = pg_faults::BackendDecoder::new();
    decoder.push(&got);
    let notice = decoder.next_frame().unwrap().expect("the warning arrives");
    assert_eq!(notice.kind(), BackendKind::NoticeResponse);
    assert_eq!(field(&notice, b'C').as_deref(), Some("25P01"));
    assert!(decoder.next_frame().unwrap().is_none());
    let stats = proxy.await.unwrap().expect("a cut is not an error");
    assert!(stats.cut);
    // The CommandComplete and the ReadyForQuery.
    assert_eq!(stats.swallowed_frames, 2);
}

#[tokio::test]
async fn an_autocommit_statement_has_no_commit_tag() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "autocommit", &mut witness).await;

    // Outside BEGIN the server commits the INSERT by itself and answers with
    // the statement's own tag, so the rule for the COMMIT tag never fires.
    let (mut client, proxy) = connected_with(&t, vec![Rule::drop_commit_reply()]).await;
    let mut watcher = CommitWatcher::new();
    let insert = run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    assert_eq!(insert[0].command_tag(), Some("INSERT 0 1"));
    assert!(insert.iter().all(|m| watcher.observe(m).is_none()));
    assert_eq!(last_status(&insert), Some(TransactionStatus::Idle));
    client.send(&terminate()).await;
    let stats = proxy.await.unwrap().expect("clean end");
    assert_eq!((stats.faults, stats.cut), (0, false));
    assert_eq!(
        insert_one(&mut witness, &table).await.as_deref(),
        Some("23505"),
        "the autocommitted row is there"
    );

    // The way to lose the reply of an autocommit statement is its own tag.
    let rule = Rule::new(Matcher::command_complete("INSERT 0 1"), Action::DropReply).unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    client
        .send(&query(&format!("INSERT INTO {table} VALUES (2)")))
        .await;
    assert!(client.read_to_cut().await.is_empty());
    assert!(proxy.await.unwrap().unwrap().cut);
    assert_eq!(
        sqlstate(&run(&mut witness, &format!("INSERT INTO {table} VALUES (2)")).await).as_deref(),
        Some("23505"),
        "the server committed the row whose reply was dropped"
    );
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

/// One field (`b'C'` for the SQLSTATE, `b'S'` for the severity) of an
/// `ErrorResponse` or `NoticeResponse` body.
fn field(message: &pg_faults::BackendMessage, wanted: u8) -> Option<String> {
    let mut body = message.body();
    while let Some((&code, rest)) = body.split_first() {
        if code == 0 {
            break;
        }
        let end = rest.iter().position(|b| *b == 0)?;
        if code == wanted {
            return Some(String::from_utf8_lossy(&rest[..end]).into_owned());
        }
        body = &rest[end + 1..];
    }
    None
}

/// The SQLSTATE of an `ErrorResponse`, if the reply holds one.
fn sqlstate(frames: &[pg_faults::BackendMessage]) -> Option<String> {
    let error = frames
        .iter()
        .find(|m| m.kind() == BackendKind::ErrorResponse)?;
    field(error, b'C')
}

/// Prefix of every table these tests create. Used to find leftovers.
const TABLE_PREFIX: &str = "pg_faults_wire_";

/// A table older than this is a leftover of a run that was killed.
const STALE_AFTER_SECS: u64 = 3600;

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// Drops the tables of killed earlier runs: ours by prefix, and old enough
/// (the creation time is the last part of the name) that no live run owns them.
async fn sweep_stale_tables(witness: &mut Client) {
    let sweep = format!(
        "DO $$ DECLARE r record; BEGIN \
         FOR r IN SELECT tablename FROM pg_tables \
           WHERE schemaname = current_schema() \
             AND tablename LIKE 'pg\\_faults\\_wire\\_%' \
             AND CASE WHEN tablename ~ '_[0-9]+$' \
                 THEN substring(tablename from '[0-9]+$')::bigint END \
                 < {} \
         LOOP EXECUTE format('DROP TABLE IF EXISTS %I', r.tablename); END LOOP; \
         END $$",
        unix_now() - STALE_AFTER_SECS
    );
    if let Some(code) = sqlstate(&run(witness, &sweep).await) {
        eprintln!("could not sweep old test tables: SQLSTATE {code}");
    }
}

/// A table of one test. It is dropped when the guard goes out of scope, so it
/// goes away when an assertion fails or the test panics. A run that is killed
/// outright cannot clean up; its tables are swept by the next run
/// (`sweep_stale_tables`).
struct TestTable {
    name: String,
    target: Target,
}

impl std::fmt::Display for TestTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.name)
    }
}

impl TestTable {
    /// Creates a table with a primary key; the key makes a second insert of
    /// the same id wait for, and then collide with, an earlier transaction.
    ///
    /// The name carries the process id, which keeps two runs against one
    /// database apart, and the time, which tells the sweep how old a leftover
    /// is.
    async fn create(target: &Target, test: &str, witness: &mut Client) -> Self {
        sweep_stale_tables(witness).await;
        // Built before the CREATE so a failing CREATE still drops what it made.
        let table = Self {
            name: format!("{TABLE_PREFIX}{test}_{}_{}", std::process::id(), unix_now()),
            target: target.clone(),
        };
        let created = run(
            witness,
            &format!("CREATE TABLE {table} (id int PRIMARY KEY)"),
        )
        .await;
        assert_eq!(sqlstate(&created), None);
        table
    }
}

impl Drop for TestTable {
    fn drop(&mut self) {
        // Drop cannot await, and it may run while a panic unwinds, so it must
        // not panic itself: a thread with its own runtime does the cleanup
        // and a failure is reported on stderr.
        let target = self.target.clone();
        let name = self.name.clone();
        let cleanup = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            runtime.block_on(async {
                let mut witness = direct(&target).await;
                // A connection of the test that is still closing could hold a lock.
                run(&mut witness, "SET lock_timeout = '5s'").await;
                match sqlstate(&run(&mut witness, &format!("DROP TABLE IF EXISTS {name}")).await) {
                    None => Ok(()),
                    Some(code) => Err(format!("SQLSTATE {code}")),
                }
            })
        });
        if let Ok(Err(error)) | Err(error) = cleanup
            .join()
            .map_err(|_| "the cleanup thread panicked".to_string())
        {
            eprintln!("could not drop {}: {error}", self.name);
        }
    }
}

/// Inserts id 1 on the witness connection and reports the SQLSTATE of the
/// failure, if any. If a transaction that inserted id 1 is still open this
/// waits for it; 23505 means one of them committed.
async fn insert_one(witness: &mut Client, table: &TestTable) -> Option<String> {
    sqlstate(&run(witness, &format!("INSERT INTO {table} VALUES (1)")).await)
}

#[tokio::test]
async fn a_lost_commit_reply_leaves_the_transaction_committed() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "lost_reply", &mut witness).await;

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
        insert_one(&mut witness, &table).await.as_deref(),
        Some("23505")
    );
}

#[tokio::test]
async fn a_lost_commit_reply_in_the_extended_protocol_leaves_the_transaction_committed() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "lost_reply_ext", &mut witness).await;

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
        insert_one(&mut witness, &table).await.as_deref(),
        Some("23505")
    );
}

/// Whether the server allows two-phase commit: `max_prepared_transactions` is 0
/// by default. CI raises it.
async fn prepared_transactions_allowed(witness: &mut Client) -> bool {
    let shown = run(witness, "SHOW max_prepared_transactions").await;
    let allowed = !shown[1].body().ends_with(b"\0\0\0\x010");
    if !allowed {
        eprintln!("skipped: max_prepared_transactions is 0");
    }
    allowed
}

/// Prepares an insert of id 1 under `name`, then sends COMMIT PREPARED through
/// a proxy with `rule`, which must cut the connection without an answer.
/// Returns what a retry on a new connection is told. The retry also
/// commits what the cut left prepared, so it runs before the assertions: a
/// prepared transaction would keep the table locked.
async fn retried_commit_prepared(t: &Target, table: &TestTable, rule: Rule) -> Option<String> {
    let name = format!("{table}_2pc");
    let commit = format!("COMMIT PREPARED '{name}'");
    let (mut client, proxy) = connected_with(t, vec![rule]).await;
    run(&mut client, "BEGIN").await;
    run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    let prepared = run(&mut client, &format!("PREPARE TRANSACTION '{name}'")).await;
    client.send(&query(&commit)).await;
    let got = client.read_to_cut().await;
    let stats = proxy.await.unwrap();
    let retried = sqlstate(&run(&mut direct(t).await, &commit).await);

    assert_eq!(prepared[0].command_tag(), Some("PREPARE TRANSACTION"));
    assert!(got.is_empty(), "the client got an answer");
    let stats = stats.expect("a cut is not an error");
    assert_eq!((stats.faults, stats.cut), (1, true));
    retried
}

#[tokio::test]
async fn a_lost_commit_prepared_reply_makes_the_retry_fail_although_it_committed() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    if !prepared_transactions_allowed(&mut witness).await {
        return;
    }
    let table = TestTable::create(&t, "lost_2pc", &mut witness).await;
    let retried = retried_commit_prepared(&t, &table, Rule::drop_commit_reply()).await;
    // undefined_object: the server no longer knows the name, because the first
    // COMMIT PREPARED went through. The row is there.
    assert_eq!(retried.as_deref(), Some("42704"));
    assert_eq!(
        insert_one(&mut witness, &table).await.as_deref(),
        Some("23505")
    );
}

#[tokio::test]
async fn a_commit_prepared_cut_before_it_is_sent_can_be_retried() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    if !prepared_transactions_allowed(&mut witness).await {
        return;
    }
    let table = TestTable::create(&t, "cut_2pc", &mut witness).await;
    let rule = Rule::new(Matcher::commit_request(), Action::CutBefore).unwrap();
    // The prepared transaction outlives the connection, unlike an open one.
    assert_eq!(retried_commit_prepared(&t, &table, rule).await, None);
    assert_eq!(
        insert_one(&mut witness, &table).await.as_deref(),
        Some("23505")
    );
}

#[tokio::test]
async fn a_commit_cut_before_it_is_sent_is_rolled_back() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "cut_before", &mut witness).await;

    let rule = Rule::new(Matcher::commit_request(), Action::CutBefore).unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    run(&mut client, "BEGIN").await;
    run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    client.send(&query("COMMIT")).await;
    assert!(client.read_to_cut().await.is_empty());
    assert!(proxy.await.unwrap().unwrap().cut);

    // The insert of the cut transaction holds the key until the server notices
    // the dead connection and rolls it back; then this insert goes through.
    assert_eq!(insert_one(&mut witness, &table).await, None);
}

#[tokio::test]
async fn a_commit_cut_inside_never_commits() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    // Only the type byte, the header, part of the text, all but the last byte.
    for (i, bytes) in [1, 5, 8, usize::MAX].into_iter().enumerate() {
        let table = TestTable::create(&t, &format!("cut_inside_{i}"), &mut witness).await;
        let rule = Rule::new(Matcher::commit_request(), Action::CutInside { bytes }).unwrap();
        let (mut client, proxy) = connected_with(&t, vec![rule]).await;
        run(&mut client, "BEGIN").await;
        run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
        client.send(&query("COMMIT")).await;
        assert!(client.read_to_cut().await.is_empty());
        assert!(proxy.await.unwrap().unwrap().cut);

        // Waits for the end of the cut transaction, then finds the key free.
        assert_eq!(insert_one(&mut witness, &table).await, None, "{bytes}");
    }
}

#[tokio::test]
async fn a_commit_reply_cut_inside_leaves_the_transaction_committed() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let reply = encode_message(b'C', b"COMMIT\0");
    for (i, bytes) in [1, 5, 8, usize::MAX].into_iter().enumerate() {
        let table = TestTable::create(&t, &format!("reply_inside_{i}"), &mut witness).await;
        let rule = Rule::new(Matcher::commit_complete(), Action::CutInside { bytes }).unwrap();
        let (mut client, proxy) = connected_with(&t, vec![rule]).await;
        run(&mut client, "BEGIN").await;
        run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
        client.send(&query("COMMIT")).await;
        // The client is left with a part of the reply and a dead connection.
        let got = client.read_to_cut().await;
        assert_eq!(got, reply[..bytes.min(reply.len() - 1)]);
        assert!(proxy.await.unwrap().unwrap().cut);

        // The server committed: the same key again is a duplicate.
        assert_eq!(
            insert_one(&mut witness, &table).await.as_deref(),
            Some("23505"),
            "{bytes}"
        );
    }
}

/// The ids in the table, in order, read on the witness connection as one
/// comma-separated string (empty for an empty table).
async fn ids(witness: &mut Client, table: &TestTable) -> String {
    let frames = run(
        witness,
        &format!("SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') FROM {table}"),
    )
    .await;
    let row = frames
        .iter()
        .find(|m| m.kind() == BackendKind::DataRow)
        .expect("the aggregate returns one row");
    // Field count (2 bytes), length (4 bytes), then the text.
    String::from_utf8(row.body()[6..].to_vec()).unwrap()
}

#[tokio::test]
async fn a_cut_before_a_matched_insert_leaves_no_row() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "sql_cut", &mut witness).await;

    // The second INSERT into the table is cut before the server sees it. The
    // text is matched without regard to case, and the SELECT is not counted.
    let rule = Rule::new(
        Matcher::sql_contains(format!("insert into {table}")).nth(2),
        Action::CutBefore,
    )
    .unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    run(&mut client, &format!("INSERT INTO {table} VALUES (1)")).await;
    run(&mut client, &format!("SELECT id FROM {table}")).await;
    client
        .send(&query(&format!("Insert Into {table} VALUES (2)")))
        .await;
    assert!(client.read_to_cut().await.is_empty());
    let stats = proxy.await.unwrap().expect("a cut is not an error");
    assert!(stats.cut);
    assert_eq!(stats.faults, 1);

    // Autocommit: the first row is committed, the second never existed.
    assert_eq!(ids(&mut witness, &table).await, "1");
}

#[tokio::test]
async fn a_cut_before_a_matched_execute_leaves_no_row() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "sql_cut_ext", &mut witness).await;

    let rule = Rule::new(
        Matcher::sql_contains(format!("insert into {table}")),
        Action::CutBefore,
    )
    .unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    let mut batch = Vec::new();
    batch.extend_from_slice(&parse(&format!("INSERT INTO {table} VALUES (1)")));
    batch.extend_from_slice(&bind());
    batch.extend_from_slice(&execute());
    batch.extend_from_slice(&sync());
    client.send(&batch).await;
    // The server got Parse and Bind, not the Execute, and had flushed nothing.
    assert!(client.read_to_cut().await.is_empty());
    assert!(proxy.await.unwrap().unwrap().cut);

    assert_eq!(ids(&mut witness, &table).await, "");
}

/// Adds the next id, so every execution of the same statement leaves one more row.
fn insert_next(table: &TestTable) -> String {
    format!("INSERT INTO {table} SELECT coalesce(max(id), 0) + 1 FROM {table}")
}

async fn exchange(client: &mut Client, bytes: &[u8]) -> Vec<pg_faults::BackendMessage> {
    client.send(bytes).await;
    client.read_until_ready().await
}

fn tags(frames: &[pg_faults::BackendMessage]) -> Vec<&str> {
    frames.iter().filter_map(|m| m.command_tag()).collect()
}

#[tokio::test]
async fn a_later_execution_of_a_prepared_statement_is_cut() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "cached", &mut witness).await;

    let rule = Rule::new(
        Matcher::sql_contains(format!("insert into {table}")).nth(3),
        Action::CutBefore,
    )
    .unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    let prepare = [parse_named("ins", &insert_next(&table)), sync()].concat();
    exchange(&mut client, &prepare).await;
    for _ in 0..2 {
        let done = exchange(&mut client, &run_prepared("ins")).await;
        assert_eq!(tags(&done), ["INSERT 0 1"]);
    }
    client.send(&run_prepared("ins")).await;
    client.read_to_cut().await;
    assert_eq!(proxy.await.unwrap().unwrap().faults, 1);

    assert_eq!(ids(&mut witness, &table).await, "1,2");
}

#[tokio::test]
async fn a_cut_after_a_matched_execute_leaves_the_autocommit_statement_uncommitted() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "cut_after_execute", &mut witness).await;

    // The Sync that would commit is behind the Execute and is never sent.
    let rule = Rule::new(
        Matcher::sql_contains(format!("insert into {table}")),
        Action::CutAfter,
    )
    .unwrap();
    let (mut client, proxy) = connected_with(&t, vec![rule]).await;
    let mut batch = parse_named("", &format!("INSERT INTO {table} VALUES (1)")).to_vec();
    batch.extend_from_slice(&run_prepared(""));
    client.send(&batch).await;
    client.read_to_cut().await;
    assert!(proxy.await.unwrap().unwrap().cut);

    // Waits for the cut transaction to end, then finds the key free.
    assert_eq!(insert_one(&mut witness, &table).await, None);
}

#[tokio::test]
async fn statement_tracking_follows_what_the_server_does() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let table = TestTable::create(&t, "tracking", &mut witness).await;

    let rule = Rule::new(
        Matcher::sql_contains(format!("insert into {table}")),
        Action::delay(Duration::ZERO),
    )
    .unwrap();
    let mut proxy = Proxy::bind("127.0.0.1:0", t.host_port.clone())
        .await
        .unwrap()
        .with_rule(rule);
    let addr = proxy.local_addr().unwrap();
    let mut events = proxy.events();
    let proxy = tokio::spawn(async move { proxy.accept_one().await });
    let mut c = Client::connect(addr).await;
    c.send(&startup(&t.user, &t.database)).await;
    c.read_until_ready().await;
    let mut faults = move || {
        let mut n = 0;
        while let Ok(event) = events.try_recv() {
            n += u32::from(matches!(event, pg_faults::Event::Fault(_)));
        }
        n
    };
    let insert = insert_next(&table);
    let prepare = |name: &str, sql: &str| [parse_named(name, sql), sync()].concat();

    // A name in use: the server refuses the second Parse and keeps the first.
    exchange(&mut c, &prepare("a", "SELECT 1")).await;
    let refused = exchange(&mut c, &prepare("a", &insert)).await;
    assert_eq!(sqlstate(&refused).as_deref(), Some("42P05"));
    let ran = exchange(&mut c, &run_prepared("a")).await;
    assert_eq!((tags(&ran), faults()), (vec!["SELECT 1"], 0));

    // A statement parsed once, forgotten by each of the ways to drop it.
    for forget in ["DEALLOCATE b", "DEALLOCATE ALL", "DISCARD ALL"] {
        exchange(&mut c, &prepare("b", &insert)).await;
        let ran = exchange(&mut c, &run_prepared("b")).await;
        assert_eq!((tags(&ran), faults()), (vec!["INSERT 0 1"], 1), "{forget}");
        run(&mut c, forget).await;
        let gone = exchange(&mut c, &run_prepared("b")).await;
        assert_eq!(sqlstate(&gone).as_deref(), Some("26000"), "{forget}");
        assert_eq!(faults(), 0, "{forget}");
    }

    // Run from a prepared statement they keep the unnamed statement.
    for forget in ["DEALLOCATE ALL", "DISCARD ALL"] {
        exchange(&mut c, &prepare("drop", forget)).await;
        exchange(&mut c, &prepare("", &insert)).await;
        let dropped = exchange(&mut c, &run_prepared("drop")).await;
        assert_eq!((tags(&dropped), faults()), (vec![forget], 0));
        let ran = exchange(&mut c, &run_prepared("")).await;
        assert_eq!((tags(&ran), faults()), (vec!["INSERT 0 1"], 1), "{forget}");
    }

    // Closing a statement leaves a portal bound from it usable, although the
    // protocol documentation says otherwise: the Execute runs and is counted.
    exchange(&mut c, &prepare("c", &insert)).await;
    run(&mut c, "BEGIN").await;
    let bind_and_close = [bind_portal("p", "c"), close(b'S', "c"), sync()].concat();
    assert_eq!(sqlstate(&exchange(&mut c, &bind_and_close).await), None);
    let ran = exchange(&mut c, &[execute_portal("p"), sync()].concat()).await;
    assert_eq!((tags(&ran), faults()), (vec!["INSERT 0 1"], 1));
    run(&mut c, "ROLLBACK").await;

    // A Sync sent behind the Execute of a COPY is read in copy mode and
    // ignored; the replies must still be counted right after it.
    exchange(&mut c, &prepare("d", &insert)).await;
    let mut copy = parse_named("", &format!("COPY {table} FROM STDIN")).to_vec();
    copy.extend_from_slice(&run_prepared(""));
    c.send(&copy).await;
    // CopyData "90", CopyDone, Sync.
    let data = [
        encode_message(b'd', b"90\n"),
        encode_message(b'c', &[]),
        sync(),
    ]
    .concat();
    let done = exchange(&mut c, &data).await;
    assert_eq!(tags(&done), ["COPY 1"]);
    let bad = exchange(&mut c, &prepare("e", &format!("{insert} )"))).await;
    assert_eq!(sqlstate(&bad).as_deref(), Some("42601"));
    let none = exchange(&mut c, &run_prepared("e")).await;
    assert_eq!((sqlstate(&none).as_deref(), faults()), (Some("26000"), 0));
    let ran = exchange(&mut c, &run_prepared("d")).await;
    assert_eq!((tags(&ran), faults()), (vec!["INSERT 0 1"], 1));

    c.send(&terminate()).await;
    proxy.await.unwrap().expect("clean end");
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

/// Whether a table exists, read past the proxy.
async fn table_exists(witness: &mut Client, table: &str) -> bool {
    sqlstate(&run(witness, &format!("SELECT 1 FROM {table}")).await).as_deref() != Some("42P01")
}

#[tokio::test]
async fn a_failing_test_leaves_no_table_behind() {
    let t = target_or_skip!();
    let (sender, receiver) = std::sync::mpsc::channel();
    let target = t.clone();
    // A task that panics after the table exists, as a failed assertion would.
    // The panic message on stderr is expected.
    let failing = tokio::spawn(async move {
        let mut witness = direct(&target).await;
        let table = TestTable::create(&target, "panics", &mut witness).await;
        sender.send(table.name.clone()).unwrap();
        panic!("a failed assertion in the middle of a test");
    });
    assert!(failing.await.unwrap_err().is_panic());

    let table = receiver.recv().unwrap();
    let mut witness = direct(&t).await;
    let leaked = table_exists(&mut witness, &table).await;
    if leaked {
        run(&mut witness, &format!("DROP TABLE {table}")).await;
    }
    assert!(!leaked, "{table} was left behind by a panicking test");
}

#[tokio::test]
async fn a_table_left_by_a_killed_run_is_swept_at_the_next_start() {
    let t = target_or_skip!();
    let mut witness = direct(&t).await;
    let now = unix_now();
    // Same naming as a test's table: what a killed run leaves is two hours
    // old, what a concurrent run holds right now is not.
    let stale = format!("{TABLE_PREFIX}sweep_1_{}", now - 7200);
    let fresh = format!("{TABLE_PREFIX}sweep_2_{now}");
    for table in [&stale, &fresh] {
        run(
            &mut witness,
            &format!("CREATE TABLE IF NOT EXISTS {table} (id int)"),
        )
        .await;
    }

    let created = TestTable::create(&t, "sweeps", &mut witness).await;
    let stale_left = table_exists(&mut witness, &stale).await;
    let fresh_left = table_exists(&mut witness, &fresh).await;
    drop(created);
    run(
        &mut witness,
        &format!("DROP TABLE IF EXISTS {stale}, {fresh}"),
    )
    .await;
    assert!(!stale_left, "{stale} should have been dropped");
    assert!(
        fresh_left,
        "{fresh} belongs to a run that may still be going"
    );
}
