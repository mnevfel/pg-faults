# Changelog

Versions follow semantic versioning. Dates are ISO dates.

## [Unreleased]

### Added

- `Matcher::sql_contains(text)` selects a client `Query` or `Parse` whose SQL text contains `text`, so a rule can cut or delay one statement, for example `Rule::new(Matcher::sql_contains("INSERT INTO orders").nth(2), Action::CutBefore)`. The comparison ignores ASCII case and nothing else (no whitespace normalisation, no SQL parsing). `.nth` and `.from` count the messages it selects, per connection, as for the other matchers. `Bind` and `Execute` of a prepared statement carry no SQL text and are not matched: a statement parsed once is matched once, at its `Parse`.
- The spec grammar and the command line take it as the target `sql_contains=<text>`, for example `cut-before:sql_contains=INSERT INTO orders@2,conn=1`. In the text, `\,`, `\@` and `\\` stand for a comma, an at sign and a backslash; `SpecError::BadEscape` reports any other backslash. Specs without `sql_contains=` read exactly as before.
- Tests against a real server show that a `CutBefore` on a matched `INSERT`, as a `Query` and as a `Parse`, leaves no row.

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
