# AevDB

A Rust-based graph database project built around a labeled Property Graph model, with a long-term goal of distributed operation.

**Project status: early development.** The repository currently contains initial documentation and a Rust workspace scaffold. It is not yet a usable database. Graph operations, durable storage, query execution, server functionality, and distributed replication remain planned work.

## Direction

- **Data model:** Labeled Property Graph
- **Language:** Rust
- **Initial architecture:** Embedded database library; no server process required
- **Long-term architecture goal:** Optional server access and distributed operation

## Development strategy

AevDB will be developed as an embedded Rust database first. Applications will use it through Rust APIs in the same process, and the database will store data locally.

An HTTP server, network API, and cluster services are intentionally deferred. They may be added as separate components after the single-node engine has reliable storage, graph operations, transactions, recovery, and operational tests. The core database must not depend on a server being present.

## Repository layout

```text
.
├── Cargo.toml
├── crates/
│   ├── aevdb-core/
│   ├── aevdb-storage/
│   └── aevdb-graph/
└── docs/
    ├── ARCHITECTURE.md
    ├── ROADMAP.md
    └── SPECIFICATION.md
```

The `aevdb-server` directory, if retained during development, is a future placeholder and is not part of the initial workspace build.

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

A successful build does not mean database functionality is implemented.

## Development principles

1. Prove single-node correctness before adding network services.
2. Keep the core engine usable without a server or external service.
3. Specify durability, transaction, and consistency guarantees before claiming them.
4. Test crash recovery and failure paths.
5. Record major architecture choices as ADRs.
6. Keep documentation aligned with implemented behavior.

## License

The project is intended to use Apache-2.0. Add the license text before publishing a release.
