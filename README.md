# AevDB

A Rust-based embedded graph database built around a labeled Property Graph model, with a long-term goal of optional server access and distributed operation.

**Project status: early implementation.** A first embedded database API, indexed in-memory graph engine, core graph types, atomic write batches, and a checksummed append-only WAL are implemented. The project is not production-ready: range, composite, and edge-property indexes, scalable transaction logging, automatic checkpoint scheduling, query language, server APIs, and replication are not implemented. WAL backup and restore-by-opening-a-copy are available.

## Direction

- **Data model:** Labeled Property Graph
- **Language:** Rust
- **Initial architecture:** Embedded database library; no server process required
- **Long-term goal:** Optional server access and distributed operation

## Development strategy

Applications use AevDB directly through Rust APIs in the same process. AevDB manages its local WAL file and reconstructs graph state when reopened. An HTTP server, network API, and cluster services are intentionally deferred until the single-node engine has reliable storage, transactions, recovery, and operational tests.

## Workspace

```text
.
├── Cargo.toml
├── crates/
│   ├── aevdb/          # Public embedded database API
│   ├── aevdb-cli/      # Local administration CLI
│   ├── aevdb-core/     # IDs, values, node and edge records
│   ├── aevdb-graph/    # In-memory graph operations and traversal
│   ├── aevdb-storage/  # Checksummed append-only WAL
│   └── aevdb-server/   # Future placeholder; not in the workspace
└── docs/
    ├── ARCHITECTURE.md
    ├── ROADMAP.md
    └── SPECIFICATION.md
```

## Current capabilities

- Typed node and edge identifiers.
- Node labels, relationship types, and nested property values.
- Validation of property names and finite floating-point values.
- In-memory node/edge CRUD, maintained label/relationship/adjacency indexes, exact-match node property indexes, and bounded breadth-first traversal.
- Local WAL append, checksum verification, replay, and truncation of an incomplete final record.
- Embedded database open/reopen and persistence of node/edge mutations.
- Atomic multi-operation write batches stored as one ordered mutation record.
- Manual WAL checkpointing and compaction to a durable graph snapshot.
- Explicit database close with final WAL sync.
- Consistent WAL backup to a new file; a backup can be restored by opening that file.
- Point-in-time graph/WAL diagnostics through the Rust API and CLI.
- A local CLI for database statistics, checkpointing, and backups.

## Example

The current API is intentionally small. Add this dependency from a Rust application:

```toml
[dependencies]
aevdb = { path = "../AevDB/crates/aevdb" }
```

Then open a local WAL and write a node:

```rust
use aevdb::{Database, NodeId, NodeRecord, Properties};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = Database::open("./data/aevdb.wal")?;
    let node = NodeRecord::new(
        NodeId(1),
        vec!["Person".to_owned()],
        Properties::new(),
    )?;
    db.insert_node(node)?;

    // A batch is committed as one WAL record.
    let second_node = NodeRecord::new(
        NodeId(2),
        vec!["Project".to_owned()],
        Properties::new(),
    )?;
    db.write_batch(|graph| {
        graph.insert_node(second_node)?;
        Ok(())
    })?;
    Ok(())
}
```

This first version uses a single-writer WAL and reconstructs the graph in memory. A lock file prevents concurrent opens; after an unclean process termination, verify the old process is gone before manually removing the stale `.lock` file. Do not use it for irreplaceable or production data yet. WAL growth can be controlled with the manual `Database::checkpoint()` method. Automatic/background checkpoint scheduling is not implemented.

## Build and test

Requires Rust 1.85 or newer.

```bash
cargo fmt --all
cargo test --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
```

GitHub Actions passed all 45 tests and Clippy on both Linux and Windows in run `163` (commit `d24801a`). CI runs Rust formatting in its validation workspace. The suite includes restart, WAL rotation, backup, index, mixed-operation batch, query, explicit close, operational statistics, sustained batch/checkpoint, and abrupt-process-termination recovery tests.

## Local CLI

No server process is needed. From the repository root:

```bash
cargo run -p aevdb-cli -- stats ./data/aevdb.wal
cargo run -p aevdb-cli -- checkpoint ./data/aevdb.wal
cargo run -p aevdb-cli -- backup ./data/aevdb.wal ./data/aevdb-backup.wal
```

## Documentation

- [Operations Guide](docs/OPERATIONS.md)
- [Contributing](CONTRIBUTING.md)
- [Development and Maintenance Policy](docs/DEVELOPMENT_POLICY.md)
- [Security Policy](SECURITY.md)
- [Technical Specification](docs/SPECIFICATION.md)
- [Architecture Overview](docs/ARCHITECTURE.md)
- [Development Roadmap](docs/ROADMAP.md)

## Development principles

1. Prove single-node correctness before adding network services.
2. Keep the core engine usable without a server or external service.
3. Specify durability, transaction, and consistency guarantees before claiming them.
4. Test crash recovery and failure paths.
5. Record major architecture choices as ADRs.
6. Keep documentation aligned with implemented behavior.

## License

The project is intended to use Apache-2.0. Add the license text before publishing a release.


### Configuration and observability

The embedded API supports validated resource limits through `DatabaseConfig` and point-in-time diagnostics through `Database::stats()`. Optional `DatabaseEvent` callbacks report successful mutation commits, checkpoints, and backups. A standalone metrics exporter and persistent log sink are not yet implemented; see [Operations](docs/OPERATIONS.md).


### AevQL and performance checks

AevDB includes an experimental, read-only AevQL subset and a repeatable release-mode workload benchmark. See [Operations](docs/OPERATIONS.md) for supported syntax, planner behavior, and benchmark invocation. The query language is not Cypher-compatible and is not yet a stable public contract.


### Optional HTTP server

A separate, optional HTTP process exposes authenticated health, statistics, and read-only AevQL endpoints. Embedded use remains serverless. See [HTTP API documentation](docs/HTTP_API.md) before enabling network access.


### Distributed replication status

The `aevdb-cluster` crate establishes an isolated OpenRaft integration boundary and validates initial cluster settings. It is not a working replicated database yet: durable Raft storage, graph state-machine application, peer transport, snapshots, and multi-node fault tests remain required. See [ADR 0001](docs/adr/0001-raft-consensus-integration.md).


### Observability

AevDB supports durable JSONL database events, authenticated Prometheus metrics, and optional OpenTelemetry OTLP request metrics. See [Observability](docs/OBSERVABILITY.md).


### Endurance and scale testing

The repository includes a configurable large-scale endurance workload and a scheduled GitHub Actions workflow. It builds a graph, continues mixed writes and indexed reads, checkpoints periodically, then reopens and validates the graph. The scheduled baseline has not yet completed; see [endurance workflow](.github/workflows/endurance.yml).


### Cluster prototype status

The cluster crate now contains a durable Raft command journal and checksummed snapshot-file foundation. It is not yet a functioning replicated database; the OpenRaft storage-trait adapter, graph state machine, peer transport, and three-node fault tests remain. See [Cluster foundation](docs/CLUSTER.md).
