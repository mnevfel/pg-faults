# pg-faults

A fault-injection proxy for PostgreSQL tests: it sits between a client and the server, understands the wire protocol, and will apply faults by message type, such as dropping the server's reply to a COMMIT.

**Status: work in progress, not released.** The frame layer, COMMIT recognition and a pass-through proxy exist. The fault rules do not exist yet, so today the proxy cannot inject any fault. Nothing is published to crates.io.

## What exists today

- A frame decoder for protocol 3.0 in both directions. It accepts bytes in any split, handles startup-phase frames that have no type byte (`StartupMessage`, `SSLRequest`, `GSSENCRequest`, `CancelRequest`), rejects frames over a configurable length, and keeps the exact bytes of every frame.
- Message kinds for the messages a rule will need: `Query`, `Parse`, `Bind`, `Execute`, `Sync`, `Terminate`, `CommandComplete`, `ReadyForQuery`, `ErrorResponse` and the rest of the protocol's message set. An unknown tag is kept as `Unknown` and forwarded.
- Recognition of a COMMIT. `CommitWatcher` follows the server's stream and marks the `CommandComplete` with tag `COMMIT` and the `ReadyForQuery` after it. `is_commit_request` recognises a bare COMMIT in a client `Query` or `Parse`.
- A tokio proxy that forwards frames unchanged and answers `SSLRequest` and `GSSENCRequest` with `N`.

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

## Why

When a connection dies while COMMIT is in flight, the client cannot know whether the transaction committed. The server may have committed and the reply may be lost, or the COMMIT may never have arrived. Code that retries blindly can apply a change twice. Testing that case needs a fault at exactly the right message, which a protocol-blind TCP proxy cannot do. pg-faults parses the frames so a rule can say "drop the reply to COMMIT" instead of "cut after N bytes".

## Planned

Not built yet: rules to drop the reply to a message type, cut the connection after the N-th message, and delay a message, with a seed for reproducible runs; a small command-line tool; an example with a Rust client that shows the lost-COMMIT case.

## Limits

- Plain TCP only. `SSLRequest` and `GSSENCRequest` are answered with `N`, so a client that requires TLS (`sslmode=require` or stricter) cannot connect through the proxy. Use `sslmode=disable` or `prefer`.
- Protocol 3 only. A startup message for another major version ends the connection with an error.
- The default length limit for a frame is 16 MiB (PostgreSQL allows 1 GiB). A larger frame ends the connection; raise the limit with `with_max_frame_len`.
- COMMIT recognition on the client side reads SQL text. It does not see a COMMIT inside a multi-statement string, behind SQL comments, or `COMMIT PREPARED`. The server-side `CommitWatcher` has no such blind spot but sees a COMMIT only after the server has answered.
- Authentication is passed through untouched. The tests use a server that trusts the user (no password).
- `Proxy::run` does not report why a connection ended; `Proxy::accept_one` does.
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
