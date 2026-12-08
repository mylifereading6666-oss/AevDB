# Contributing to AevDB

AevDB is an early-stage Rust database project. Interfaces and persisted formats may change before a stable release.

## Development environment

- Rust 1.85 or newer
- rustfmt
- Clippy

## Before submitting code changes

Run these commands from the repository root when you are contributing code:

```bash
cargo fmt --all
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

These are contributor-side checks. Users are not expected to build the project, run its test suite, or perform manual testing simply to use AevDB or report a problem. See the [Development and Maintenance Policy](docs/DEVELOPMENT_POLICY.md).

For storage changes, add tests for restart recovery, incomplete writes, corruption handling, and compatibility where applicable. For graph changes, test index consistency after every mutation type.

## Design expectations

- Keep the embedded engine independent of server and network code.
- Do not claim a durability or transaction guarantee without tests that demonstrate it.
- Treat persisted-format changes as compatibility-sensitive.
- Prefer small, reviewable changes with focused tests.
- Update the specification and roadmap when behavior changes.
- Keep unverified behavior and known limitations explicit.

## Reporting problems and requesting features

Use [GitHub Issues](https://github.com/mylifereading6666-oss/AevDB/issues) to report a bug or request an improvement. Include the observed and expected behavior, reproduction steps, environment, and relevant error output when available. Never include credentials, access tokens, or private database contents.

For suspected security vulnerabilities, follow [SECURITY.md](SECURITY.md) rather than publishing sensitive details in a public issue.

## Reporting changes

For code contributions, describe the problem, the behavior changed, checks actually run, known limitations, and any persisted-format or API compatibility impact.
