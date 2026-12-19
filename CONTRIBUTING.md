# Contributing

Bug reports and small fixes are welcome.

Before you open an issue, look at the open ones and at the Limits section of the README. A useful report has the version, the smallest way to reproduce the problem, and what you expected instead.

For anything bigger than a small fix, open an issue first so we can agree on the shape before you write it. pg-faults is for PostgreSQL only and stays that way; a request for a general-purpose network fault tool is out of scope.

Pull requests:

- One change per pull request.
- Add a test that fails before the change and passes after it.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test` must pass (the tests that need a server are skipped without one; run them when your change touches the proxy).
- Follow the style of the code around your change.

The tests in `tests/postgres.rs` and `tests/sqlx_retry.rs` run against a real server when `PG_FAULTS_TEST_URL` is set, for example `postgres://postgres@127.0.0.1:5432/postgres` (a user that needs no password).

Releases are published to crates.io from a `v<version>` tag by the Publish workflow, through crates.io trusted publishing, so no registry token is stored in the repository.

Contributions are released under the repository's MIT license.
