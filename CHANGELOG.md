# Changelog

Versions follow semantic versioning. Dates are ISO dates.

## 0.1.0 (2026-12-15)

First release.

### Added

- Frame layer for protocol 3.0: incremental decoders for both directions, startup-phase frames without a type byte, a length guard, typed message kinds.
- Recognition of a COMMIT request and of the server's reply to it.
- A pass-through proxy that answers `SSLRequest` and `GSSENCRequest` with `N`.
- Rules: `Matcher` (kind, direction, n-th occurrence, command tag, bare COMMIT request) and `Action` (`DropReply`, `CutAfter`, `CutBefore`, `Delay`), `Rule::drop_commit_reply` and `Rule::cut_after`, probabilities per rule.
- A seed for probabilistic rules and jittered delays, from a built-in SplitMix64 generator (no new dependency).
- Events: `Proxy::with_event_handler` and `Proxy::events` report connections, applied faults and, from `Proxy::run`, how each connection ended.
- `Rule::on_connection(n)` limits a rule to one connection, so a retry on a new connection is not faulted again.
- Rule specs as text: `"cut-after:commit_complete@2,p=0.3".parse::<Rule>()`, with `SpecError` and the grammar in the `spec` module docs.
- The `pg-faults` command: `--listen`, `--upstream`, `--rule` (repeatable), `--seed`, `--json`; event lines on stderr as text or one JSON object per line. No new dependency. The help and the README say that `sslmode=require` cannot work through the proxy.
- A sqlx test (dev-dependency only): a lost COMMIT reply, a naive retry against a retry with an idempotency key. It runs when `PG_FAULTS_TEST_URL` is set. The tables of this test and of the wire tests are dropped when a test ends, also when it fails, and tables of a killed run are swept by the next one.
- `ConnectionStats` gained `faults`, `swallowed_frames` and `cut`.
