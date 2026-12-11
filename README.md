# pg-faults

A fault-injection proxy for PostgreSQL tests: it sits between a client and the server, understands the wire protocol, and will apply faults by message type, such as dropping the server's reply to a COMMIT.

**Status: work in progress, not released.** The frame layer, COMMIT recognition, the proxy and the fault rules exist. There is no command-line tool yet, and nothing is published to crates.io.

## What exists today

- A frame decoder for protocol 3.0 in both directions. It accepts bytes in any split, handles startup-phase frames that have no type byte (`StartupMessage`, `SSLRequest`, `GSSENCRequest`, `CancelRequest`), rejects frames over a configurable length, and keeps the exact bytes of every frame.
- Message kinds for the messages a rule will need: `Query`, `Parse`, `Bind`, `Execute`, `Sync`, `Terminate`, `CommandComplete`, `ReadyForQuery`, `ErrorResponse` and the rest of the protocol's message set. An unknown tag is kept as `Unknown` and forwarded.
- Recognition of a COMMIT. `CommitWatcher` follows the server's stream and marks the `CommandComplete` with tag `COMMIT` and the `ReadyForQuery` after it. `is_commit_request` recognises a bare COMMIT in a client `Query` or `Parse`.
- A tokio proxy that forwards frames unchanged and answers `SSLRequest` and `GSSENCRequest` with `N`.
- Rules: a `Matcher` (message kind, direction, n-th occurrence) and an `Action` (drop the reply to a COMMIT, cut, delay). See the next section.
- A seed for reproducible runs: probabilistic rules and jittered delays draw from a small built-in generator (SplitMix64), so the same seed and the same conversation give the same faults.
- Events: a callback or a channel reports every connection, every fault that was applied and how each connection ended.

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

Running the proxy in front of a local server:

```rust,no_run
use pg_faults::Proxy;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let proxy = Proxy::bind("127.0.0.1:6432", "127.0.0.1:5432").await?;
    proxy.run().await
}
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
| `Matcher::commit_complete()` | the server's `CommandComplete` with tag `COMMIT`: the server committed |
| `Matcher::command_complete(tag)` | a `CommandComplete` with exactly this tag |
| `Matcher::commit_request()` | a `Query` or `Parse` whose text is a bare COMMIT, before the server has seen it |

Narrow a matcher with `.nth(n)` (only the n-th selected message of a connection, from 1) or `.from(n)` (the n-th and every later one).

| Action | What the proxy does |
| --- | --- |
| `Action::DropReply` | on a server message: swallows it and the rest of the reply up to and including `ReadyForQuery`, then closes the connection. With `Matcher::commit_complete()` this is the lost-reply case. |
| `Action::CutAfter` | forwards the message, then closes the connection |
| `Action::CutBefore` | closes the connection without forwarding the message: on a COMMIT, the server never gets it and rolls the transaction back |
| `Action::delay(d)`, `Action::delay_between(min, max)` | holds the message back before forwarding it. **It holds the other direction too**: see Limits. |

`Rule::drop_commit_reply()` and `Rule::cut_after(direction, n)` are shortcuts. `.with_probability(p)` makes a rule apply to a selected message only with probability `p`, drawn from the seed. `.on_connection(n)` limits a rule to the n-th connection the proxy accepted, so the connection a client opens after the fault is left alone. `.named(..)` puts a name into the fault events.

Faults are reported to a handler (`Proxy::with_event_handler`) or a channel (`Proxy::events`) as `Event::Connected`, `Event::Fault` and, from `Proxy::run`, `Event::Closed` with the outcome of the connection, so a connection that fails is no longer silent. `Proxy::seed()` returns the seed in use, taken from the clock when none was set; log it to repeat a run.

## Why

When a connection dies while COMMIT is in flight, the client cannot know whether the transaction committed. The server may have committed and the reply may be lost, or the COMMIT may never have arrived. Code that retries blindly can apply a change twice. Testing that case needs a fault at exactly the right message, which a protocol-blind TCP proxy cannot do. pg-faults parses the frames so a rule can say "drop the reply to COMMIT" instead of "cut after N bytes".

## Planned

Not built yet: a small command-line tool; an example with a Rust client that shows the lost-COMMIT case.

## Limits

- Plain TCP only. `SSLRequest` and `GSSENCRequest` are answered with `N`, so a client that requires TLS (`sslmode=require` or stricter) cannot connect through the proxy. Use `sslmode=disable` or `prefer`.
- Protocol 3 only. A startup message for another major version ends the connection with an error.
- The default length limit for a frame is 16 MiB (PostgreSQL allows 1 GiB). A larger frame ends the connection; raise the limit with `with_max_frame_len`.
- COMMIT recognition on the client side reads SQL text. It does not see a COMMIT inside a multi-statement string, behind SQL comments, or `COMMIT PREPARED`. The server-side `CommitWatcher` has no such blind spot but sees a COMMIT only after the server has answered.
- Authentication is passed through untouched. The tests use a server that trusts the user (no password).
- A delay holds the whole connection. Both directions are served by one task, so while the proxy waits to forward a message nothing moves the other way either: replies already waiting at the proxy are held up as well. It models a stalled link, not a slow one-way path. Delays need a tokio runtime with the time driver enabled (`#[tokio::main]` has it; a hand-built runtime needs `enable_time` or `enable_all`).
- Rules see regular messages only. The startup-phase frames (`StartupMessage`, `SSLRequest`, `GSSENCRequest`, `CancelRequest`) are not matched and not counted.
- `Action::DropReply` swallows up to the next `ReadyForQuery`. If the client never sends the message that makes the server send one (a `Sync` after `Execute`, or the next `Query`), the connection stays swallowed until the client gives up. Messages the client sends in the meantime are still forwarded to the server.
- A cut closes both sockets without a goodbye. The client sees end of stream, or a reset when the proxy still held unread bytes; the server sees the connection die without a `Terminate`.
- Seeds are per connection: each connection draws from a generator derived from the seed and the connection's number, the order in which the proxy accepted it. The faults of a run are reproducible when the conversation is.
- `Event::Closed` is sent by `Proxy::run`; `Proxy::accept_one` returns the same outcome instead. A handler runs on the task of the connection and holds it up while it runs.
- It is a test tool: no connection pooling, no access control, not meant for production traffic.
- Tested on Linux in CI and on macOS locally. The tests that need a real server run against PostgreSQL 15, 16, 17 and 18 in CI. The minimum supported Rust version is 1.85, checked in CI.
- `CancelRequest` frames are decoded and forwarded but no test covers a real cancel.

## Development

```sh
cargo test
```

The tests in `tests/postgres.rs` need a server and run only when `PG_FAULTS_TEST_URL` is set; without it they print a note and pass:

```sh
PG_FAULTS_TEST_URL=postgres://postgres@127.0.0.1:5432/postgres cargo test --test postgres
```

## License

MIT. See [LICENSE](https://github.com/mnevfel/pg-faults/blob/main/LICENSE).
