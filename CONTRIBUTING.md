# Contributing to AevDB

AevDB is an early-stage Rust database project. Interfaces and persisted formats may change before a stable release.

## Development environment

- Rust 1.85 or newer
- rustfmt
- Clippy

## Before submitting changes

Run these commands from the repository root:

```bash
cargo fmt --all
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

For storage changes, add tests for restart recovery, incomplete writes, corruption handling, and compatibility where applicable. For graph changes, test index consistency after every mutation type.

## Design expectations

- Keep the embedded engine independent of server and network code.
- Do not claim a durability or transaction guarantee without tests that demonstrate it.
- Treat persisted-format changes as compatibility-sensitive.
- Prefer small, reviewable changes with focused tests.
- Update the specification and roadmap when behavior changes.

## Reporting changes

Describe the problem, the behavior changed, tests run, known limitations, and any persisted-format or API compatibility impact.
