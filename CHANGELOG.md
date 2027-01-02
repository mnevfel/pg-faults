# Changelog

Versions follow semantic versioning. Dates are ISO dates.

## [Unreleased]

## [0.4.0] - 2027-01-02

### Added

- `Action::DelayOneWay` (`Action::delay_one_way`, `Action::delay_one_way_between`) holds a message back, and what follows it in the same direction, while the other direction goes on. `Action::Delay` still holds both. The spec grammar and the command line take it as `delay-one-way:<target>:<time>`; the event is `FaultKind::DelayOneWay`, `delay_one_way` in the output.
- Tests against a real server show what a retry of `COMMIT PREPARED` gets when the first attempt was lost before the server saw it (success) and after it committed (SQLSTATE 42704).
- `tests/sqlx_retry.rs` and the README table cover a retry that reuses its order reference with a different item: `ON CONFLICT ... DO NOTHING` accepts it and the change is lost. Reading the stored row back, with a second statement or with `ON CONFLICT ... DO SELECT` on PostgreSQL 19, lets the application notice.
- The tests that need a server also run against PostgreSQL 19 in CI.

### Changed

- `COMMIT PREPARED` counts as a commit: `Matcher::commit_complete`, `Rule::drop_commit_reply` and `CommitWatcher` select its reply, `Matcher::commit_request`, `is_commit_statement` and `is_commit_tag` recognise it. On a connection that uses both, it takes part in `.nth` and `.from`. To select plain `COMMIT` replies only, as before, use `Matcher::command_complete("COMMIT")`.

## [0.3.0] - 2026-12-29

### Added

- `Action::CutInside { bytes }` breaks the connection in the middle of a message: it forwards the first `bytes` bytes of the frame, never the whole frame, then closes both sides. It works in both directions. A COMMIT cut this way never commits; a COMMIT reply cut this way leaves the transaction committed while the client sees a broken connection. 0 bytes is refused with `RuleError::CutInsideNeedsBytes`.
- The spec grammar and the command line take it as `cut-inside:<target>:<bytes>`, for example `cut-inside:commit_complete:5`; `SpecError::BadBytes` reports a count that is not a whole number.
- `FaultKind::CutInside { sent }` says how many bytes were sent. On the command line the text event reads `cut_inside after 5 bytes`, and every JSON fault event has a new field `sent_bytes`, `null` for the other faults.

### Fixed

- A cut by a rule no longer loses messages the proxy had already forwarded. When a side was slow to read and had sent bytes the proxy had not read, closing its socket reset the connection and dropped what was still queued for it, although the messages were reported as forwarded. Every cut now ends the stream in order on both sides. A side that sends more after the cut can still get a reset (see Limits in the README).

## [0.2.0] - 2026-12-26

### Added

- `Matcher::sql_contains(text)` selects the client message that runs SQL containing `text`, so a rule can cut or delay one statement, for example `Rule::new(Matcher::sql_contains("INSERT INTO orders").nth(2), Action::CutBefore)`. That message is a simple `Query`, or the first `Execute` of a portal whose prepared statement holds the text, also when the statement was parsed long before, as with a client that caches prepared statements. `Parse` and `Bind` are not selected, so one run counts once for `.nth` and `.from`. The comparison ignores ASCII case and nothing else (no whitespace normalisation, no SQL parsing).
- For this the proxy follows each connection's prepared statements and portals: unnamed replacement, `Close`, the end of a transaction, `Parse` and `Bind` the server rejects, `DEALLOCATE`, `DISCARD ALL` and pipelining, with bounded memory. A connection with no `sql_contains` rule is not followed. What is not followed is listed under Limits in the README.
- The spec grammar and the command line take it as the target `sql_contains=<text>`, for example `cut-before:sql_contains=INSERT INTO orders@2,conn=1`. In the text, `\,`, `\@` and `\\` stand for a comma, an at sign and a backslash; `SpecError::BadEscape` reports any other backslash. Specs without `sql_contains=` read exactly as before.
- Tests against a real server, one of them with sqlx and its statement cache, cut a later execution of a prepared statement and check which rows the server kept.

## [0.1.1] - 2026-12-18

### Fixed

- `Proxy::run` no longer ends when `accept` fails for a reason that passes (`EMFILE`, `ENFILE`, `ECONNABORTED`, `ECONNRESET`, `ENOBUFS` and the network errors `accept(2)` lists as retryable). It reports `Event::AcceptFailed` and accepts again after 50 ms, doubling to at most 1 s while the errors keep coming. Other accept errors still end `run`. The command line prints the new event as text or as `{"event":"accept_failed",...}`.

### Documentation

- `Matcher::commit_complete`, `Rule::drop_commit_reply` and the README Limits say that only an explicit `BEGIN` ... `COMMIT` is matched. A statement that commits by itself outside a transaction block (autocommit) is answered with its own tag and is not matched: use `Matcher::command_complete` with that tag, for example `INSERT 0 1`.
- The server sends the `COMMIT` command tag also for a `COMMIT` with no open transaction, after a `WARNING` (SQLSTATE 25P01), and commits nothing. The docs of `commit_complete`, `CommitWatcher`, `is_commit_tag`, `CommitReply` and the README no longer say that the tag proves a commit. Three tests against a real server (`tests/postgres.rs`) pin this behaviour down.
- The README opens with badges instead of a statement about the published version, and the `p=0.3` example says "about 3 in 10".

## [0.1.0] - 2026-12-15

First release.

### Added

- Frame layer for protocol 3.0: incremental decoders for both directions, startup-phase frames without a type byte, a length guard, typed message kinds.
- Recognition of a COMMIT request and of the server's reply to it.
- A pass-through proxy that answers `SSLRequest` and `GSSENCRequest` with `N`.
- Rules: `Matcher` (kind, direction, n-th occurrence, command tag, bare COMMIT request) and `Action` (`DropReply`, `CutAfter`, `CutBefore`, `Delay`), `Rule::drop_commit_reply` and `Rule::cut_after`, probabilities per rule.
- A seed for probabilistic rules and jittered delays, from a built-in SplitMix64 generator, so the crate needs no random-number dependency.
- Events: `Proxy::with_event_handler` and `Proxy::events` report connections, applied faults and, from `Proxy::run`, how each connection ended.
- `Rule::on_connection(n)` limits a rule to one connection, so a retry on a new connection is not faulted again.
- Rule specs as text: `"cut-after:commit_complete@2,p=0.3".parse::<Rule>()`, with `SpecError` and the grammar in the `spec` module docs.
- The `pg-faults` command: `--listen`, `--upstream`, `--rule` (repeatable), `--seed`, `--json`; event lines on stderr as text or one JSON object per line. Arguments are parsed by hand, with no extra dependency. The help and the README say that `sslmode=require` cannot work through the proxy.
- A sqlx test (dev-dependency only): a lost COMMIT reply, a naive retry against a retry with an idempotency key. It runs when `PG_FAULTS_TEST_URL` is set. The tables of this test and of the wire tests are dropped when a test ends, also when it fails, and tables of a killed run are swept by the next one.
- `ConnectionStats` reports `faults`, `swallowed_frames` and `cut`.
