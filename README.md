# AevDB

A Rust-based distributed graph database project built around a labeled Property Graph model.

**Project status: early development.** The repository currently contains initial documentation and a Rust workspace scaffold. It is not yet a usable database. Durable storage, graph operations, query execution, the HTTP API, and distributed replication remain planned work.

## Direction

- **Data model:** Labeled Property Graph
- **Language:** Rust
- **Architecture goal:** Distributed
- **Initial engineering target:** Correct, testable single-node foundation

## Repository layout

```text
.
├── Cargo.toml
├── crates/
│   ├── aevdb-core/
│   ├── aevdb-storage/
│   ├── aevdb-graph/
│   └── aevdb-server/
└── docs/
    ├── ARCHITECTURE.md
    ├── ROADMAP.md
    └── SPECIFICATION.md
```

## Documentation

- [Technical Specification](docs/SPECIFICATION.md)
- [Architecture Overview](docs/ARCHITECTURE.md)
- [Development Roadmap](docs/ROADMAP.md)

## Build

Requires Rust 1.85 or newer.

```bash
cargo fmt --all --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The server crate is currently a placeholder. A successful build does not mean database functionality is implemented.

## Development principles

1. Prove single-node correctness before distributed operation.
2. Specify durability, transaction, and consistency guarantees before claiming them.
3. Test crash recovery and failure paths.
4. Record major architecture choices as ADRs.
5. Keep documentation aligned with implemented behavior.

## License

The project is intended to use Apache-2.0. Add the license text before publishing a release.
