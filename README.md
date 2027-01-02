# pg-faults

A fault-injection proxy for PostgreSQL tests. It sits between a client and the server, parses the wire protocol, and applies faults by message type, for example by dropping the server's reply to a COMMIT.

[![crates.io](https://img.shields.io/crates/v/pg-faults.svg)](https://crates.io/crates/pg-faults) [![docs.rs](https://img.shields.io/docsrs/pg-faults)](https://docs.rs/pg-faults) [![CI](https://github.com/mnevfel/pg-faults/actions/workflows/ci.yml/badge.svg)](https://github.com/mnevfel/pg-faults/actions/workflows/ci.yml)

The API is documented on [docs.rs](https://docs.rs/pg-faults) and can still change before 1.0.

As a library, for a Rust test suite: `cargo add pg-faults --dev`. As a command: `cargo install pg-faults`.

## Quick start

```sh
cargo install pg-faults
pg-faults --listen 127.0.0.1:6432 --upstream 127.0.0.1:5432 \
  --rule 'drop-commit-reply,conn=1,name=lost reply' --seed 7
```

In another terminal, run a transaction through the proxy. The server commits it, the client never hears about it:

```sh
PGSSLMODE=disable psql -h 127.0.0.1 -p 6432 -U postgres \
  -c "begin; insert into demo values (1); commit;"
```

```text
BEGIN
INSERT 0 1
server closed the connection unexpectedly
...
connection to server was lost
```

The proxy prints what it did on stderr:

```text
listening on 127.0.0.1:6432, upstream 127.0.0.1:5432, 1 rule, seed 7 (repeat the run with --seed 7)
+0.676s conn 1 connected from 127.0.0.1:60159
+0.702s conn 1 fault: drop_reply on backend CommandComplete (rule 0 "lost reply", occurrence 1)
+0.702s conn 1 closed: 2 frames to the server, 19 frames to the client, 1 fault, 2 frames swallowed, cut by a rule
```

A direct connection to the server shows the row: `select count(*) from demo` returns 1. A retry on a new connection (`conn=1` leaves later connections alone) goes through. From Rust the same rule is a single line:

```rust,no_run
use pg_faults::{Proxy, Rule};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let proxy = Proxy::bind("127.0.0.1:6432", "127.0.0.1:5432")
        .await?
        .with_rule(Rule::drop_commit_reply().on_connection(1));
    proxy.run().await
}
```

Point the client at port 6432 with `sslmode=disable` or `sslmode=prefer`. The proxy speaks plain TCP, so `sslmode=require` fails by design (see Limits).

## Why

When a connection dies while COMMIT is in flight, the client cannot know whether the transaction committed. The server may have committed and the reply may be lost, or the COMMIT may never have arrived. Code that retries blindly can apply a change twice. Testing that case needs a fault at exactly the right message, which a protocol-blind TCP proxy cannot do. pg-faults parses the frames so a rule can say "drop the reply to COMMIT" instead of "cut after N bytes".

## What is in the crate

- A frame decoder for protocol 3.0 in both directions. It accepts bytes in any split, handles startup-phase frames that have no type byte (`StartupMessage`, `SSLRequest`, `GSSENCRequest`, `CancelRequest`), rejects frames over a configurable length, and keeps the exact bytes of every frame.
- Message kinds for the messages a rule can select: `Query`, `Parse`, `Bind`, `Execute`, `Sync`, `Terminate`, `CommandComplete`, `ReadyForQuery`, `ErrorResponse` and the rest of the protocol's message set. An unknown tag is kept as `Unknown` and forwarded.
- Recognition of a COMMIT. `CommitWatcher` follows the server's stream and marks the `CommandComplete` with tag `COMMIT` and the `ReadyForQuery` after it. `is_commit_request` recognises a bare COMMIT in a client `Query` or `Parse`.
- A tokio proxy that forwards frames unchanged and answers `SSLRequest` and `GSSENCRequest` with `N`.
- Rules: a `Matcher` (message kind, direction, SQL text, n-th occurrence) and an `Action` (drop the reply to a COMMIT, cut, delay). SQL text is matched each time the statement runs, also when the client prepared it earlier on the connection.
- A seed for reproducible runs: probabilistic rules and jittered delays draw from a small built-in generator (SplitMix64), so the same seed and the same conversation give the same faults.
- Events: a callback or a channel reports every connection, every fault that was applied and how each connection ended.
- A `pg-faults` command that runs the proxy with rules written as short text specs, and prints the events as text or JSON lines.

The frame layer can be used on its own:

```rust
use pg_faults::{BackendDecoder, CommitWatcher, encode_message};

let mut stream = Vec::new();
stream.extend_from_slice(&encode_message(b'C', b"COMMIT\0"));
stream.extend_from_slice(&encode_message(b'Z', b"I"));

let mut decoder = BackendDecoder::new();
let mut watcher = CommitWatcher::new();
for chunk in stream.chunks(3) {
    decoder.push(chunk);
    while let Some(message) = decoder.next_frame().unwrap() {
        println!("{:?}: {:?}", message.kind(), watcher.observe(&message));
    }
}
```

Output:

```text
CommandComplete: Some(CommandComplete)
ReadyForQuery: Some(ReadyForQuery)
```

## Rules

A `Rule` is a `Matcher` plus an `Action`. Rules are checked in the order they are added; every rule counts the messages it selects, and the first one that applies to a message acts.

```rust,no_run
use std::time::Duration;

use pg_faults::message::FrontendKind;
use pg_faults::{Action, Direction, Event, Matcher, Proxy, Rule};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let mut proxy = Proxy::bind("127.0.0.1:6432", "127.0.0.1:5432")
        .await?
        // The server commits, the client never hears about it, then the
        // connection is cut.
        .with_rule(Rule::drop_commit_reply().named("lost commit reply"))
        // The 100th message from the client is delivered, then the connection is cut.
        .with_rule(Rule::cut_after(Direction::Frontend, 100))
        // Every Query is held back for 20 to 80 ms, picked by the seeded generator,
        // for one Query in four.
        .with_rule(
            Rule::new(
                Matcher::frontend(FrontendKind::Query),
                Action::delay_between(Duration::from_millis(20), Duration::from_millis(80)),
            )
            .unwrap()
            .with_probability(0.25),
        )
        .with_seed(7);

    let mut events = proxy.events();
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if let Event::Fault(fault) = event {
                eprintln!("fault on connection {}: {:?}", fault.connection, fault.fault);
            }
        }
    });
    proxy.run().await
}
```

| Matcher | Selects |
| --- | --- |
| `Matcher::frontend(kind)`, `Matcher::backend(kind)` | messages of one kind from the client, or from the server |
| `Matcher::any(direction)` | every regular message in one direction |
| `Matcher::commit_complete()` | the server's `CommandComplete` with tag `COMMIT` or `COMMIT PREPARED`: the answer to an explicit commit. For a plain `COMMIT` with a transaction open the server committed; with none open it sends a `WARNING`, commits nothing and still sends the tag. An autocommit statement outside `BEGIN` does not match |
| `Matcher::command_complete(tag)` | a `CommandComplete` with exactly this tag, for example `INSERT 0 1` for an autocommit `INSERT` |
| `Matcher::commit_request()` | a `Query` or `Parse` whose text is a bare `COMMIT` or `COMMIT PREPARED 'name'`, before the server has seen it |
| `Matcher::sql_contains(text)` | a message that runs SQL containing `text`, ignoring ASCII case, before the server runs it: a simple `Query`, or the `Execute` of a prepared statement, however long ago it was parsed. One run counts once; `Parse` and `Bind` are not selected. Plain substring, no SQL parsing (see Limits) |

```rust
use pg_faults::{Action, Matcher, Rule};

// The second INSERT into orders of a connection never runs, whether it is sent
// as a Query or executed as a prepared statement: its transaction, if there is
// one, is rolled back, and with autocommit the row is never written.
let rule = Rule::new(
    Matcher::sql_contains("INSERT INTO orders").nth(2),
    Action::CutBefore,
)
.unwrap();
```

Narrow a matcher with `.nth(n)` (only the n-th selected message of a connection, from 1) or `.from(n)` (the n-th and every later one).

| Action | What the proxy does |
| --- | --- |
| `Action::DropReply` | on a server message: swallows it and the rest of the reply up to and including `ReadyForQuery`, then closes the connection. With `Matcher::commit_complete()` this is the lost-reply case. |
| `Action::CutAfter` | forwards the message, then closes the connection |
| `Action::CutBefore` | closes the connection without forwarding the message: on a COMMIT, the server never gets it and rolls the transaction back |
| `Action::CutInside { bytes }` | forwards the first `bytes` bytes of the message (type byte and length included, from 1, never the whole message), then closes the connection: the receiver gets a partial message and then the end of the stream. A COMMIT cut this way never commits; the server's reply to it cut this way leaves the transaction committed. |
| `Action::delay(d)`, `Action::delay_between(min, max)` | holds the message back before forwarding it. **It holds the other direction too**: see Limits. |
| `Action::delay_one_way(d)`, `Action::delay_one_way_between(min, max)` | holds the message back, and what follows it in the same direction, while the other direction goes on. With a held server message the client can still send and the server still receives, as long as it fits the socket buffers: see Limits. |

`Rule::drop_commit_reply()` and `Rule::cut_after(direction, n)` are shortcuts. `.with_probability(p)` makes a rule apply to a selected message only with probability `p`, drawn from the seed. `.on_connection(n)` limits a rule to the n-th connection the proxy accepted, so the connection a client opens after the fault is left alone. `.named(..)` puts a name into the fault events.

Faults are reported to a handler (`Proxy::with_event_handler`) or a channel (`Proxy::events`) as `Event::Connected`, `Event::Fault` and, from `Proxy::run`, `Event::Closed` with the outcome of the connection, so a connection that fails is reported. A transient accept error (no free file descriptors, a client that reset before it was accepted) is reported as `Event::AcceptFailed` and `Proxy::run` waits 50 ms, doubling to at most 1 s, and accepts again; other accept errors end `run`. `Proxy::seed()` returns the seed in use, taken from the clock when none was set; log it to repeat a run.

### Two-phase commit

`COMMIT PREPARED` has its own ambiguous reply, and it looks different from that of a plain `COMMIT`. `tests/postgres.rs` runs both cases:

| The connection is lost | What a retry of `COMMIT PREPARED` gets | Why |
| --- | --- | --- |
| before the server gets it (`cut-before:commit_request`) | success | the prepared transaction outlives the connection |
| after the server committed (`drop-commit-reply`) | SQLSTATE 42704, the name does not exist | the first attempt committed and the name is gone |

So a coordinator that retries must not read 42704 as a failed commit by itself: the name is unknown after a commit, and equally after a `ROLLBACK PREPARED` or if it never existed.

## Command line

The `pg-faults` binary is the same proxy with rules given as text. It parses its arguments by hand, so the crate depends on `bytes` and `tokio` only.

```sh
pg-faults --listen 127.0.0.1:6432 --upstream 127.0.0.1:5432 \
  --rule 'drop-commit-reply,conn=1,name=lost reply' \
  --rule 'delay:query:50ms-200ms,p=0.3' \
  --seed 7
```

The proxy answers `SSLRequest` and `GSSENCRequest` with `N`, so `sslmode=require` and stricter fail by design. Both `--help` and the Limits section below say so.

| Flag | Meaning |
| --- | --- |
| `--listen <addr>` | where to accept clients; port 0 picks a free one and the address is printed |
| `--upstream <addr>` | the PostgreSQL server, `host:port` |
| `--rule <spec>` | a fault rule; repeat it for several. They are checked in the order given and the first that applies acts |
| `--seed <n>` | seed for probabilistic rules and random delays. Without it the seed comes from the clock and is printed at start |
| `--json` | one JSON object per line instead of text |

Events go to stderr, one line each (see the Quick start for a sample). A failed accept that will be retried is reported as well.

With `--json` the same fault is `{"event":"fault","t_ms":1,"connection":1,"rule":0,"name":"lost reply","direction":"backend","message":"CommandComplete","occurrence":1,"fault":"drop_reply","delay_us":null,"sent_bytes":null}`. `delay_us` is set for `delay` and `delay_one_way`, `sent_bytes` for a `cut_inside`. The other events are `listening`, `connected` and `closed`. `t_ms` counts from the start of the process.

### Rule specs

A spec is an action with its target, then options, separated by commas:

```text
drop-commit-reply
drop-reply:<target>
cut-before:<target>
cut-after:<target>
cut-inside:<target>:<bytes>    bytes of the message to send first, from 1
delay:<target>:<time>          time is 50ms, 2s or a range such as 50ms-200ms
delay-one-way:<target>:<time>  the same, but the other direction goes on
```

A target is `frontend` or `backend` (every message in that direction), `commit_complete`, `commit_request`, `command_complete=<tag>`, `sql_contains=<text>`, or a message kind in snake case such as `query`, `parse`, `ready_for_query` or `error_response`. Kinds that exist in both directions are written `frontend.copy_data` and `backend.copy_data`. A target may end in `@N` (the N-th such message of a connection, from 1) or `@N+` (the N-th and every later one). Options are `p=<0 to 1>`, `name=<text>` and `conn=<n>`, the last one limiting the rule to the n-th connection the proxy accepts. That matters for retries: without `conn=1`, the connection a client opens after the fault is faulted again.

| Spec | Does |
| --- | --- |
| `drop-commit-reply,conn=1` | the first connection loses the reply to its COMMIT after the server committed; later connections are untouched |
| `cut-after:commit_complete@2` | the second COMMIT reply of a connection arrives, then the connection is cut |
| `cut-before:commit_request` | the COMMIT never reaches the server, which rolls the transaction back |
| `cut-inside:commit_complete:5` | the server committed; the client gets the type byte and the length of the reply, then the connection is cut |
| `delay:query:50ms-200ms,p=0.3` | about 3 in 10 `Query` messages wait 50 to 200 ms |
| `delay-one-way:commit_complete:2s` | the reply to each COMMIT arrives 2 seconds late; what the client sends meanwhile does not wait for it (see Limits) |
| `drop-reply:command_complete=PREPARE TRANSACTION` | the transaction is prepared and waits on the server; the client never hears it |
| `cut-before:sql_contains=INSERT INTO orders@2` | the second run of SQL that contains `INSERT INTO orders` (in any letter case), as a `Query` or a prepared statement, never happens |

`sql_contains=` takes the text up to the first `@` that is not escaped, or to the end of the target. Spaces, `=`, `:` and `-` are kept as written. Three characters need a backslash because they end a part of the spec: `\,` for a comma (a comma separates options), `\@` for an at sign (it starts the occurrence) and `\\` for a backslash. Any other backslash in the text is an error, and the text cannot be empty. Quote the whole spec in a shell:

```sh
pg-faults --listen 127.0.0.1:6432 --upstream 127.0.0.1:5432 \
  --rule 'cut-before:sql_contains=INSERT INTO orders (id\, total)@2,conn=1'
```

The comparison ignores ASCII case (`insert into ORDERS` matches) and nothing else: whitespace is not normalised, a letter outside ASCII must agree in case, and the text is searched as it is, so a match inside a string literal or a comment counts.

The target selects the message that runs the statement. For a simple `Query` that is the `Query`. In the extended protocol only `Parse` carries the text, so the proxy remembers per connection which prepared statement and portal names hold it, and selects the `Execute`: the first one of each portal, so fetching the rows in chunks counts once. A client that caches prepared statements is seen every time it runs one. The limits of this are listed under Limits.

`pg-faults --help` has the full grammar. In code the same text is `"cut-after:commit_complete@2".parse::<Rule>()`; see the `spec` module for the grammar and `SpecError` for what can go wrong.

## Example: a lost COMMIT, seen from sqlx

`tests/sqlx_retry.rs` runs small applications against a real server through the proxy. The proxy drops the reply to the COMMIT on the first connection only, so the server commits, the application sees a broken connection, and the retry runs on a healthy one:

```rust,no_run
use pg_faults::{Proxy, Rule};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let proxy = Proxy::bind("127.0.0.1:0", "127.0.0.1:5432")
        .await?
        .with_rule(Rule::drop_commit_reply().on_connection(1));
    let port = proxy.local_addr()?.port();
    println!("point the application at 127.0.0.1:{port} with ssl_mode(Disable)");
    proxy.run().await
}
```

| Application | What the retry does | Outcome |
| --- | --- | --- |
| retries the same `INSERT`, no unique key | inserts again | the order is stored twice |
| retries the same `INSERT`, unique `order_ref` | fails with SQLSTATE 23505 | the user sees a failure for an order that exists |
| `INSERT ... ON CONFLICT (order_ref) DO NOTHING` | inserts nothing | one row, and the retry is a success |
| the same `DO NOTHING`, but the retry carries a different item | inserts nothing | the retry is a success too, and the new item is stored nowhere |
| `DO NOTHING`, then `SELECT` the stored item in the same transaction | reads the first attempt's row | the application compares it with what it sent and notices a different item |
| `INSERT ... ON CONFLICT (order_ref) DO SELECT RETURNING item` (PostgreSQL 19) | reads the first attempt's row | the same comparison with one statement |

A row count of 0 from `DO NOTHING` says only that the key exists, not that the stored order is the one just sent. If a reference can come back with other contents, compare before reporting success.

A further test runs one `INSERT` three times on one connection. sqlx parses it once and then only binds and executes the cached statement; `Matcher::sql_contains(..).nth(3)` with `Action::CutBefore` still stops the third run, and the table holds two rows.

In every case of the lost reply the first attempt fails with `sqlx::Error::Io` and the test reads the table through a direct connection to show that the row was committed. sqlx is a dev-dependency only (`default-features = false`, features `runtime-tokio` and `postgres`); the library does not depend on it. The tests need `PG_FAULTS_TEST_URL` like those in `tests/postgres.rs` and are skipped without it.

## Limits

- Plain TCP only. `SSLRequest` and `GSSENCRequest` are answered with `N`, so a client that requires TLS (`sslmode=require` or stricter) cannot connect through the proxy. Use `sslmode=disable` or `prefer`. This holds for the command line as well.
- Protocol 3 only. A startup message for another major version ends the connection with an error.
- The default length limit for a frame is 16 MiB (PostgreSQL allows 1 GiB). A larger frame ends the connection; raise the limit with `with_max_frame_len`.
- Only an explicit `COMMIT` or `COMMIT PREPARED` is matched by `Matcher::commit_complete()` and `Rule::drop_commit_reply()`; to tell the two apart use `Matcher::command_complete` with the tag you mean. A statement that commits by itself outside a transaction block (autocommit) is answered with its own tag, so it never matches: to lose the reply of an autocommit `INSERT`, use `Matcher::command_complete("INSERT 0 1")` (spec: `command_complete=INSERT 0 1`).
- The server answers a `COMMIT` with no open transaction with a `WARNING` (SQLSTATE 25P01) and the same `COMMIT` tag, and commits nothing. `commit_complete` and `CommitWatcher` match that reply too: a match shows that the server answered a COMMIT, not that something was committed. The `WARNING` comes before the `CommandComplete`, so a drop rule delivers it and swallows the rest. The client-side `commit_request` matches the statement before the server has answered, with or without an open transaction.
- COMMIT recognition on the client side reads SQL text. It does not see a COMMIT inside a multi-statement string or behind SQL comments, nor a `COMMIT PREPARED` whose name is not a plain `'...'` literal. The server-side `CommitWatcher` has no such blind spot but sees a COMMIT only after the server has answered.
- `Matcher::sql_contains` (spec: `sql_contains=`) learns a prepared statement's text from the `Parse` the proxy forwards. These runs pass unseen: a statement made with SQL `PREPARE`, however it is run (`EXECUTE name` holds only the name, and the proxy sees no `Parse` for a `Bind` of it; the `Query` with `PREPARE name AS ...` holds the text and is selected although it runs nothing), statements run inside functions and triggers, `FunctionCall` messages and `COPY` data, which carry no SQL text, and statements prepared before the proxy saw them (not possible with a direct client, possible behind a connection pooler).
- `DEALLOCATE ALL` and `DISCARD ALL` are followed however they are sent, `DEALLOCATE <name>` only when it is the whole text of a simple `Query`. A statement dropped in another way stays remembered until its name is parsed again, so an `Execute` that the server refuses can still be counted, and if SQL `PREPARE` then makes a new statement with that name, its runs are matched against the old text.
- A message counts when the client sends it. A `Query` or `Execute` that the server then rejects, or skips because of an earlier error in the same pipeline, has been counted already.
- A message is judged as if everything sent before it succeeded. Runs that a client pipelines behind a failing batch, before the error arrives, can be missed or counted wrongly. After an error, a client that mixes `Query` with extended messages without a `Sync` between them, an unnamed statement that was replaced in the failed batch, and an extended `COPY FROM STDIN` that fails before it reads data can also lead to a missed or wrong match later on that connection.
- What is remembered per connection is bounded: names of up to 256 bytes, up to 4096 matching statements and 4096 matching portals at a time. If more than 262144 messages of one connection are waiting for the server's reply, prepared statements on that connection are no longer followed (a simple `Query` still is). Nothing reports that these limits were reached.
- `cut-after` on a matched `Execute` closes the connection before the client's `Sync` is forwarded: outside a transaction block the server does not commit the statement, except one that commits by itself while it runs (`VACUUM`, `CREATE INDEX CONCURRENTLY`, a `CALL` of a procedure with `COMMIT`). On a `Query` the server receives the whole statement and, in autocommit, commits it. To lose the reply of a committed statement, drop the server's reply (`drop-reply:command_complete=INSERT 0 1`).
- The text match is a substring test, not SQL parsing. It ignores ASCII case only (a quoted identifier, which PostgreSQL treats as case sensitive, matches in any case), does not normalise whitespace (`INSERT  INTO` with two spaces is not `INSERT INTO`), looks inside string literals and comments, does not look at parameter values, and matches a multi-statement `Query` when any statement contains the text. SQL that is not valid UTF-8 is never matched.
- `Matcher::commit_request` reads `Query` and `Parse` only: a `COMMIT` that a client prepared once and runs again is not seen. The server-side `commit_complete` sees its reply.
- Authentication is passed through untouched. The tests use a server that trusts the user (no password).
- `Action::Delay` holds the whole connection. Both directions are served by one task, so while the proxy waits to forward a message nothing moves the other way either: replies already waiting at the proxy are held up as well. It models a stalled link; for a path that is slow one way use `Action::DelayOneWay`. Delays need a tokio runtime with the time driver enabled (`#[tokio::main]` has it; a hand-built runtime needs `enable_time` or `enable_all`).
- `Action::DelayOneWay` stops reading the held direction: rules see what comes behind the held message only after the wait, and while a client message is held, a client that hangs up is noticed only then. The held message is not delivered if the connection ends first: by a cut on the other direction, because the server closed it, or because a reply could not be written to a client that has gone. A rule that selects every message waits for each one in turn.
- Each connection is read and written by one task, so a write that cannot complete stops both directions, and with them the end of a one-way delay. A client that pipelines more than the socket buffers hold while the server is still sending a large answer can hang the connection, even without any rule.
- Rules see regular messages only. The startup-phase frames (`StartupMessage`, `SSLRequest`, `GSSENCRequest`, `CancelRequest`) are not matched and not counted.
- `Action::DropReply` swallows up to the next `ReadyForQuery`. If the client never sends the message that makes the server send one (a `Sync` after `Execute`, or the next `Query`), the connection stays swallowed until the client gives up. Messages the client sends in the meantime are still forwarded to the server.
- A cut, by any rule, closes both sockets without a goodbye: the client sees the end of the stream, the server sees the connection die without a `Terminate`. On each side the proxy first ends its stream, then reads and discards what that side had already sent (up to 16 MiB), because closing with unread bytes would reset the connection and could lose what was forwarded before the cut. It does not wait for more: a side that sends something after that still gets a reset, and a reset can discard bytes it has not read yet.
- `Action::CutInside` counts from the start of the frame and never sends the last byte, so a `bytes` as large as the message or larger is lowered to its length minus 1; the fault event has the number that was sent. A partly sent message is not counted in `ConnectionStats`.
- Seeds are per connection: each connection draws from a generator derived from the seed and the connection's number, the order in which the proxy accepted it. The faults of a run are reproducible when the conversation is.
- `Event::Closed` is sent by `Proxy::run`; `Proxy::accept_one` returns the same outcome instead. A handler runs on the task of the connection and holds it up while it runs.
- It is a test tool: no connection pooling, no access control, not meant for production traffic.
- Tested on Linux in CI and on macOS locally. The tests that need a real server run against PostgreSQL 15, 16, 17, 18 and 19 in CI; the `DO SELECT` test is skipped before 19. The minimum supported Rust version is 1.85, checked in CI.
- `CancelRequest` frames are decoded and forwarded but no test covers a real cancel.

## Development

```sh
cargo test
```

The tests in `tests/postgres.rs` and `tests/sqlx_retry.rs` need a server and run only when `PG_FAULTS_TEST_URL` is set; without it they print a note and pass:

```sh
PG_FAULTS_TEST_URL=postgres://postgres@127.0.0.1:5432/postgres cargo test --test postgres --test sqlx_retry
```

The two tests of `COMMIT PREPARED` also need `max_prepared_transactions` above 0 on the server (the default is 0) and are skipped otherwise; CI sets it.

The sqlx tests create tables named `pg_faults_retry_*` and the wire tests tables named `pg_faults_wire_*`; both drop them when a test ends, also when it fails. A run that is killed cannot clean up; the next run drops such tables once they are over an hour old.

See [CONTRIBUTING.md](https://github.com/mnevfel/pg-faults/blob/main/CONTRIBUTING.md) before opening a pull request.

## License

MIT. See [LICENSE](https://github.com/mnevfel/pg-faults/blob/main/LICENSE).
