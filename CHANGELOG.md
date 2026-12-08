# Changelog

Versions follow semantic versioning. Dates are ISO dates.

## Unreleased

Nothing is released yet.

### Added

- Frame layer for protocol 3.0: incremental decoders for both directions, startup-phase frames without a type byte, a length guard, typed message kinds.
- Recognition of a COMMIT request and of the server's reply to it.
- A pass-through proxy that answers `SSLRequest` and `GSSENCRequest` with `N`.
