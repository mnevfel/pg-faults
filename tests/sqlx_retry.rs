//! A lost COMMIT reply, seen from application code written with sqlx.
//!
//! The server commits the transaction and the proxy swallows the reply, so
//! the application sees a dead connection and cannot tell whether its write
//! happened. Small applications meet that failure:
//!
//! 1. retries the insert as it is, into a table without a unique key: the
//!    order is stored twice;
//! 2. retries the insert as it is, into a table with a unique key: the retry
//!    fails with SQLSTATE 23505 although the order is placed;
//! 3. sends an idempotency key and lets the server ignore a repeat: the retry
//!    succeeds and exactly one row exists;
//! 4. does the same, but the retry carries a different item: the retry succeeds
//!    as well, and what it asked for is stored nowhere;
//! 5. reads the stored row back and compares it with what it sent: a repeat
//!    passes and a different item is noticed. PostgreSQL 19 does this in one
//!    statement with `ON CONFLICT ... DO SELECT`.
//!
//! The proxy applies the fault to the first connection only (`on_connection(1)`),
//! the way a real network failure strikes once: the retry opens a new
//! connection and gets through.
//!
//! One more test shows a statement sqlx has cached: parsed once, and still
//! selected by its SQL each time it runs.
//!
//! Like `tests/postgres.rs`, these tests run only when `PG_FAULTS_TEST_URL` is
//! set (for example `postgres://postgres@127.0.0.1:5432/postgres`). Without it
//! each test prints a note and returns.

use pg_faults::message::FrontendKind;
use pg_faults::{Action, Event, FaultEvent, Matcher, MessageKind, Proxy, Rule};
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::{Connection, Executor, PgConnection};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;

/// The test server's options, or `None` (after a note) when none is configured.
fn server_options() -> Option<PgConnectOptions> {
    let Ok(url) = std::env::var("PG_FAULTS_TEST_URL") else {
        eprintln!("skipped: PG_FAULTS_TEST_URL is not set");
        return None;
    };
    // No TLS feature is compiled into sqlx here, and the proxy declines
    // encryption anyway, so both sides ask for a plain connection.
    Some(
        PgConnectOptions::from_str(&url)
            .expect("PG_FAULTS_TEST_URL is a postgres:// URL")
            .ssl_mode(PgSslMode::Disable),
    )
}

async fn table_exists(conn: &mut PgConnection, table: &str) -> bool {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(table)
        .fetch_one(conn)
        .await
        .unwrap()
}

/// Prefix of every table these tests create. Used to find leftovers.
const TABLE_PREFIX: &str = "pg_faults_retry_";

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
async fn sweep_stale_tables(conn: &mut PgConnection) {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT tablename::text FROM pg_tables \
         WHERE schemaname = current_schema() AND tablename LIKE 'pg\\_faults\\_retry\\_%'",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    for table in tables {
        let created = table.rsplit('_').next().and_then(|t| t.parse::<u64>().ok());
        if created.is_some_and(|c| unix_now().saturating_sub(c) > STALE_AFTER_SECS) {
            conn.execute(&*format!("DROP TABLE IF EXISTS {table}"))
                .await
                .unwrap();
        }
    }
}

/// Everything one scenario needs: the app's options (through the proxy), a
/// direct connection that says what the server really holds, and the table.
///
/// The table is dropped when the scenario is dropped, so it goes away when an
/// assertion fails or the test panics. A run that is killed outright cannot
/// clean up; its tables are swept by the next run (`sweep_stale_tables`).
struct Scenario {
    server: PgConnectOptions,
    app: PgConnectOptions,
    direct: PgConnection,
    table: String,
    proxy: JoinHandle<std::io::Result<()>>,
}

impl Scenario {
    /// Returns `None` (after a note) when no test database is configured.
    async fn start(name: &str, unique_key: bool) -> Option<Self> {
        let lost_reply = |_: &str| vec![Rule::drop_commit_reply().on_connection(1)];
        Self::start_with(name, unique_key, lost_reply, |_| {}).await
    }

    /// As [`start`](Self::start), with rules that may name the scenario's table
    /// and a handler for the proxy's events.
    async fn start_with(
        name: &str,
        unique_key: bool,
        rules: impl FnOnce(&str) -> Vec<Rule>,
        events: impl Fn(Event) + Send + Sync + 'static,
    ) -> Option<Self> {
        let server = server_options()?;

        // The process id keeps two runs against one database apart; the time
        // tells the sweep how old a leftover is.
        let table = format!("{TABLE_PREFIX}{name}_{}_{}", std::process::id(), unix_now());
        let proxy = Proxy::bind(
            "127.0.0.1:0",
            format!("{}:{}", server.get_host(), server.get_port()),
        )
        .await
        .unwrap()
        .with_rules(rules(&table))
        .with_event_handler(events);
        let proxy_port = proxy.local_addr().unwrap().port();
        let proxy = tokio::spawn(proxy.run());
        let app = server.clone().host("127.0.0.1").port(proxy_port);

        let mut direct = PgConnection::connect_with(&server).await.unwrap();
        sweep_stale_tables(&mut direct).await;
        let unique = if unique_key { "UNIQUE" } else { "" };
        // Built before the CREATE so a failing CREATE still drops what it made.
        let mut scenario = Self {
            server,
            app,
            direct,
            table,
            proxy,
        };
        scenario
            .direct
            .execute(&*format!(
                "CREATE TABLE {} (id bigserial PRIMARY KEY, \
                 order_ref text NOT NULL {unique}, item text NOT NULL)",
                scenario.table
            ))
            .await
            .unwrap();
        Some(scenario)
    }

    /// Rows the server holds for an order reference, read past the proxy.
    async fn rows_for(&mut self, order_ref: &str) -> i64 {
        sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {} WHERE order_ref = $1",
            self.table
        ))
        .bind(order_ref)
        .fetch_one(&mut self.direct)
        .await
        .unwrap()
    }

    /// The item the server holds for an order reference, read past the proxy.
    async fn item_for(&mut self, order_ref: &str) -> String {
        sqlx::query_scalar(&format!(
            "SELECT item FROM {} WHERE order_ref = $1",
            self.table
        ))
        .bind(order_ref)
        .fetch_one(&mut self.direct)
        .await
        .unwrap()
    }
}

impl Drop for Scenario {
    fn drop(&mut self) {
        self.proxy.abort();
        // Drop cannot await, and it may run while a panic unwinds, so it must
        // not panic itself: a thread with its own runtime does the cleanup
        // and a failure is reported on stderr.
        let server = self.server.clone();
        let table = self.table.clone();
        let cleanup = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            runtime.block_on(async {
                let mut conn = PgConnection::connect_with(&server)
                    .await
                    .map_err(|e| e.to_string())?;
                // A connection of the test that is still closing could hold a lock.
                conn.execute("SET lock_timeout = '5s'")
                    .await
                    .map_err(|e| e.to_string())?;
                conn.execute(&*format!("DROP TABLE IF EXISTS {table}"))
                    .await
                    .map_err(|e| e.to_string())?;
                Ok::<(), String>(())
            })
        });
        if let Ok(Err(error)) | Err(error) = cleanup
            .join()
            .map_err(|_| "the cleanup thread panicked".to_string())
        {
            eprintln!("could not drop {}: {error}", self.table);
        }
    }
}

const ITEM: &str = "espresso machine";
const DO_NOTHING: &str = "ON CONFLICT (order_ref) DO NOTHING";

/// The application's write: one transaction on a fresh connection.
/// `on_conflict` is what the statement ends with.
async fn place_order(
    app: &PgConnectOptions,
    table: &str,
    order_ref: &str,
    item: &str,
    on_conflict: &str,
) -> Result<u64, sqlx::Error> {
    let mut conn = PgConnection::connect_with(app).await?;
    let mut tx = conn.begin().await?;
    let inserted = sqlx::query(&format!(
        "INSERT INTO {table} (order_ref, item) VALUES ($1, $2) {on_conflict}"
    ))
    .bind(order_ref)
    .bind(item)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(inserted)
}

/// How an application learns which item is stored under its order reference.
#[derive(Clone, Copy)]
enum ReadBack {
    /// `ON CONFLICT ... DO NOTHING`, then a `SELECT` in the same transaction.
    SecondStatement,
    /// `ON CONFLICT ... DO SELECT ... RETURNING`, PostgreSQL 19 and later.
    DoSelect,
}

/// As [`place_order`], and returns the item the server holds for the order
/// reference, for the application to compare with the one it sent.
async fn place_order_and_read_back(
    app: &PgConnectOptions,
    table: &str,
    order_ref: &str,
    item: &str,
    read_back: ReadBack,
) -> Result<String, sqlx::Error> {
    let insert = format!("INSERT INTO {table} (order_ref, item) VALUES ($1, $2)");
    let mut conn = PgConnection::connect_with(app).await?;
    let mut tx = conn.begin().await?;
    let stored = match read_back {
        ReadBack::SecondStatement => {
            sqlx::query(&format!("{insert} ON CONFLICT (order_ref) DO NOTHING"))
                .bind(order_ref)
                .bind(item)
                .execute(&mut *tx)
                .await?;
            sqlx::query_scalar(&format!("SELECT item FROM {table} WHERE order_ref = $1"))
                .bind(order_ref)
                .fetch_one(&mut *tx)
                .await?
        }
        ReadBack::DoSelect => {
            sqlx::query_scalar(&format!(
                "{insert} ON CONFLICT (order_ref) DO SELECT RETURNING item"
            ))
            .bind(order_ref)
            .bind(item)
            .fetch_one(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    Ok(stored)
}

/// A failure the application treats as "the connection broke, try again":
/// an I/O error, as opposed to an error the server answered with.
fn is_connection_failure(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Io(_))
}

#[tokio::test]
async fn naive_retry_stores_the_order_twice() {
    let Some(mut s) = Scenario::start("twice", false).await else {
        return;
    };

    let first = place_order(&s.app, &s.table, "order-1", ITEM, "").await;
    let error = first.expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    // The server committed; only the client does not know.
    assert_eq!(s.rows_for("order-1").await, 1);

    // The application retries, as retry libraries do for a broken connection.
    place_order(&s.app, &s.table, "order-1", ITEM, "")
        .await
        .expect("the retry goes through a healthy connection");
    assert_eq!(s.rows_for("order-1").await, 2, "one order, stored twice");
}

#[tokio::test]
async fn naive_retry_hits_a_unique_violation_for_an_order_that_exists() {
    let Some(mut s) = Scenario::start("unique", true).await else {
        return;
    };

    let error = place_order(&s.app, &s.table, "order-1", ITEM, "")
        .await
        .expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    assert_eq!(s.rows_for("order-1").await, 1);

    let error = place_order(&s.app, &s.table, "order-1", ITEM, "")
        .await
        .expect_err("the retry collides with the first insert");
    let sqlx::Error::Database(database) = &error else {
        panic!("expected a database error, got {error:?}");
    };
    assert_eq!(database.code().as_deref(), Some("23505"));
    // The user is told the order failed twice. It exists once.
    assert_eq!(s.rows_for("order-1").await, 1);
}

#[tokio::test]
async fn retry_with_an_idempotency_key_is_safe() {
    let Some(mut s) = Scenario::start("key", true).await else {
        return;
    };

    let error = place_order(&s.app, &s.table, "order-1", ITEM, DO_NOTHING)
        .await
        .expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    assert_eq!(s.rows_for("order-1").await, 1);

    // The same retry now succeeds. It inserts nothing: the first attempt
    // already did, and the application can treat the order as placed.
    let inserted = place_order(&s.app, &s.table, "order-1", ITEM, DO_NOTHING)
        .await
        .expect("the retry is accepted");
    assert_eq!(inserted, 0, "the key was already recorded");
    assert_eq!(s.rows_for("order-1").await, 1);
}

#[tokio::test]
async fn do_nothing_accepts_a_retry_that_asks_for_something_else() {
    let Some(mut s) = Scenario::start("other", true).await else {
        return;
    };

    let error = place_order(&s.app, &s.table, "order-1", ITEM, DO_NOTHING)
        .await
        .expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");

    // The user changes the order before trying again, and the application
    // sends the same reference. Nothing tells it that the change is lost.
    let inserted = place_order(&s.app, &s.table, "order-1", "grinder", DO_NOTHING)
        .await
        .expect("the retry is accepted");
    assert_eq!(inserted, 0, "the same answer as for an exact repeat");
    assert_eq!(s.rows_for("order-1").await, 1);
    assert_eq!(s.item_for("order-1").await, ITEM);
}

/// The lost reply, an exact repeat and a retry with another item, for an
/// application that compares the stored item with the one it sent.
async fn reading_back_tells_a_repeat_from_a_change(mut s: Scenario, read_back: ReadBack) {
    let error = place_order_and_read_back(&s.app, &s.table, "order-1", ITEM, read_back)
        .await
        .expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    assert_eq!(s.rows_for("order-1").await, 1);

    let stored = place_order_and_read_back(&s.app, &s.table, "order-1", ITEM, read_back)
        .await
        .expect("the repeat is accepted");
    assert_eq!(stored, ITEM, "the order is placed as it was sent");

    let stored = place_order_and_read_back(&s.app, &s.table, "order-1", "grinder", read_back)
        .await
        .expect("the server accepts the retry; the application has to compare");
    assert_eq!(stored, ITEM, "not the grinder this retry asked for");
    assert_eq!(s.rows_for("order-1").await, 1);
}

#[tokio::test]
async fn a_second_statement_reads_the_stored_item_back() {
    let Some(s) = Scenario::start("select", true).await else {
        return;
    };
    reading_back_tells_a_repeat_from_a_change(s, ReadBack::SecondStatement).await;
}

#[tokio::test]
async fn do_select_reads_the_stored_item_back_in_one_statement() {
    let Some(mut s) = Scenario::start("doselect", true).await else {
        return;
    };
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
        .fetch_one(&mut s.direct)
        .await
        .unwrap();
    if version < 190_000 {
        eprintln!("skipped: ON CONFLICT ... DO SELECT needs PostgreSQL 19, this is {version}");
        return;
    }
    reading_back_tells_a_repeat_from_a_change(s, ReadBack::DoSelect).await;
}

#[tokio::test]
async fn a_cached_statement_is_cut_at_a_later_execution() {
    let faults: Arc<Mutex<Vec<FaultEvent>>> = Arc::default();
    let seen = faults.clone();
    // The third INSERT of a connection never reaches the server. The second
    // rule changes nothing and reports every Parse.
    let rules = |table: &str| {
        let third = Matcher::sql_contains(format!("insert into {table}")).nth(3);
        let parses = Matcher::frontend(FrontendKind::Parse);
        vec![
            Rule::new(third, Action::CutBefore).unwrap(),
            Rule::new(parses, Action::delay(Duration::ZERO)).unwrap(),
        ]
    };
    let record = move |event| {
        if let Event::Fault(fault) = event {
            seen.lock().unwrap().push(fault);
        }
    };
    let Some(mut s) = Scenario::start_with("cached", false, rules, record).await else {
        return;
    };

    let insert = format!(
        "INSERT INTO {} (order_ref, item) VALUES ($1, 'grinder')",
        s.table
    );
    let mut app = PgConnection::connect_with(&s.app).await.unwrap();
    for _ in 0..2 {
        sqlx::query(&insert)
            .bind("order-1")
            .execute(&mut app)
            .await
            .unwrap();
    }
    let error = sqlx::query(&insert)
        .bind("order-1")
        .execute(&mut app)
        .await
        .expect_err("the third execution is cut");
    assert!(is_connection_failure(&error), "{error:?}");
    assert_eq!(s.rows_for("order-1").await, 2);

    // sqlx parsed the statement once; the cut came at its third Execute.
    let kinds: Vec<MessageKind> = faults.lock().unwrap().iter().map(|f| f.message).collect();
    assert_eq!(
        kinds,
        [
            MessageKind::Frontend(FrontendKind::Parse),
            MessageKind::Frontend(FrontendKind::Execute)
        ]
    );
}

#[tokio::test]
async fn a_failing_test_leaves_no_table_behind() {
    let Some(server) = server_options() else {
        return;
    };
    let (sender, receiver) = std::sync::mpsc::channel();
    // A task that panics after the table exists, as a failed assertion would.
    // The panic message on stderr is expected.
    let failing = tokio::spawn(async move {
        let s = Scenario::start("panics", false).await.unwrap();
        sender.send(s.table.clone()).unwrap();
        panic!("a failed assertion in the middle of a scenario");
    });
    assert!(failing.await.unwrap_err().is_panic());

    let table = receiver.recv().unwrap();
    let mut direct = PgConnection::connect_with(&server).await.unwrap();
    let leaked = table_exists(&mut direct, &table).await;
    if leaked {
        direct
            .execute(&*format!("DROP TABLE {table}"))
            .await
            .unwrap();
    }
    assert!(!leaked, "{table} was left behind by a panicking test");
}

#[tokio::test]
async fn a_table_left_by_a_killed_run_is_swept_at_the_next_start() {
    let Some(server) = server_options() else {
        return;
    };
    let mut direct = PgConnection::connect_with(&server).await.unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Same naming as a scenario's table: what a killed run leaves is two
    // hours old, what a concurrent run holds right now is not.
    let stale = format!("pg_faults_retry_sweep_1_{}", now - 7200);
    let fresh = format!("pg_faults_retry_sweep_2_{now}");
    for table in [&stale, &fresh] {
        direct
            .execute(&*format!("CREATE TABLE IF NOT EXISTS {table} (id int)"))
            .await
            .unwrap();
    }

    let s = Scenario::start("sweeps", false).await.unwrap();
    let stale_left = table_exists(&mut direct, &stale).await;
    let fresh_left = table_exists(&mut direct, &fresh).await;
    drop(s);
    for table in [&stale, &fresh] {
        direct
            .execute(&*format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
    }
    assert!(!stale_left, "{stale} should have been dropped");
    assert!(
        fresh_left,
        "{fresh} belongs to a run that may still be going"
    );
}
