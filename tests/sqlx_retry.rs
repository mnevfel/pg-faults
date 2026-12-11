//! A lost COMMIT reply, seen from application code written with sqlx.
//!
//! The server commits the transaction and the proxy swallows the reply, so
//! the application sees a dead connection and cannot tell whether its write
//! happened. Three small applications meet that failure:
//!
//! 1. retries the insert as it is, into a table without a unique key: the
//!    order is stored twice;
//! 2. retries the insert as it is, into a table with a unique key: the retry
//!    fails with SQLSTATE 23505 although the order is placed;
//! 3. sends an idempotency key and lets the server ignore a repeat: the retry
//!    succeeds and exactly one row exists.
//!
//! The proxy applies the fault to the first connection only (`on_connection(1)`),
//! the way a real network failure strikes once: the retry opens a new
//! connection and gets through.
//!
//! Like `tests/postgres.rs`, these tests run only when `PG_FAULTS_TEST_URL` is
//! set (for example `postgres://postgres@127.0.0.1:5432/postgres`). Without it
//! each test prints a note and returns.

use pg_faults::{Proxy, Rule};
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::{Connection, Executor, PgConnection};
use std::str::FromStr;
use tokio::task::JoinHandle;

/// Everything one scenario needs: the app's options (through the proxy), a
/// direct connection that says what the server really holds, and the table.
struct Scenario {
    app: PgConnectOptions,
    direct: PgConnection,
    table: String,
    proxy: JoinHandle<std::io::Result<()>>,
}

impl Scenario {
    /// Returns `None` (after a note) when no test database is configured.
    async fn start(name: &str, unique_key: bool) -> Option<Self> {
        let Ok(url) = std::env::var("PG_FAULTS_TEST_URL") else {
            eprintln!("skipped: PG_FAULTS_TEST_URL is not set");
            return None;
        };
        // No TLS feature is compiled into sqlx here, and the proxy declines
        // encryption anyway, so both sides ask for a plain connection.
        let server = PgConnectOptions::from_str(&url)
            .expect("PG_FAULTS_TEST_URL is a postgres:// URL")
            .ssl_mode(PgSslMode::Disable);

        let proxy = Proxy::bind(
            "127.0.0.1:0",
            format!("{}:{}", server.get_host(), server.get_port()),
        )
        .await
        .unwrap()
        .with_rule(Rule::drop_commit_reply().on_connection(1));
        let proxy_port = proxy.local_addr().unwrap().port();
        let proxy = tokio::spawn(proxy.run());
        let app = server.clone().host("127.0.0.1").port(proxy_port);

        let mut direct = PgConnection::connect_with(&server).await.unwrap();
        let table = format!("pg_faults_retry_{name}_{}", std::process::id());
        let unique = if unique_key { "UNIQUE" } else { "" };
        direct
            .execute(&*format!("DROP TABLE IF EXISTS {table}"))
            .await
            .unwrap();
        direct
            .execute(&*format!(
                "CREATE TABLE {table} (id bigserial PRIMARY KEY, \
                 order_ref text NOT NULL {unique}, item text NOT NULL)"
            ))
            .await
            .unwrap();
        Some(Self {
            app,
            direct,
            table,
            proxy,
        })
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

    async fn finish(mut self) {
        self.proxy.abort();
        self.direct
            .execute(&*format!("DROP TABLE {}", self.table))
            .await
            .unwrap();
    }
}

/// The application's write: one transaction on a fresh connection.
/// `on_conflict` is what the statement ends with; it is the only thing the
/// three applications do differently.
async fn place_order(
    app: &PgConnectOptions,
    table: &str,
    order_ref: &str,
    on_conflict: &str,
) -> Result<u64, sqlx::Error> {
    let mut conn = PgConnection::connect_with(app).await?;
    let mut tx = conn.begin().await?;
    let inserted = sqlx::query(&format!(
        "INSERT INTO {table} (order_ref, item) VALUES ($1, 'espresso machine') {on_conflict}"
    ))
    .bind(order_ref)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    tx.commit().await?;
    Ok(inserted)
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

    let first = place_order(&s.app, &s.table, "order-1", "").await;
    let error = first.expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    // The server committed; only the client does not know.
    assert_eq!(s.rows_for("order-1").await, 1);

    // The application retries, as retry libraries do for a broken connection.
    place_order(&s.app, &s.table, "order-1", "")
        .await
        .expect("the retry goes through a healthy connection");
    assert_eq!(s.rows_for("order-1").await, 2, "one order, stored twice");

    s.finish().await;
}

#[tokio::test]
async fn naive_retry_hits_a_unique_violation_for_an_order_that_exists() {
    let Some(mut s) = Scenario::start("unique", true).await else {
        return;
    };

    let error = place_order(&s.app, &s.table, "order-1", "")
        .await
        .expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    assert_eq!(s.rows_for("order-1").await, 1);

    let error = place_order(&s.app, &s.table, "order-1", "")
        .await
        .expect_err("the retry collides with the first insert");
    let sqlx::Error::Database(database) = &error else {
        panic!("expected a database error, got {error:?}");
    };
    assert_eq!(database.code().as_deref(), Some("23505"));
    // The user is told the order failed twice. It exists once.
    assert_eq!(s.rows_for("order-1").await, 1);

    s.finish().await;
}

#[tokio::test]
async fn retry_with_an_idempotency_key_is_safe() {
    let Some(mut s) = Scenario::start("key", true).await else {
        return;
    };
    let idempotent = "ON CONFLICT (order_ref) DO NOTHING";

    let error = place_order(&s.app, &s.table, "order-1", idempotent)
        .await
        .expect_err("the COMMIT reply was dropped");
    assert!(is_connection_failure(&error), "{error:?}");
    assert_eq!(s.rows_for("order-1").await, 1);

    // The same retry now succeeds. It inserts nothing: the first attempt
    // already did, and the application can treat the order as placed.
    let inserted = place_order(&s.app, &s.table, "order-1", idempotent)
        .await
        .expect("the retry is accepted");
    assert_eq!(inserted, 0, "the key was already recorded");
    assert_eq!(s.rows_for("order-1").await, 1);

    s.finish().await;
}
