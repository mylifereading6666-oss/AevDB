# AevDB

A Rust-based labeled property graph database with an embedded core, an optional HTTP server, and an experimental OpenRaft distributed runtime.

**Project status: experimental prototype.** The embedded graph engine, checksummed WAL, atomic write batches, read-only AevQL subset, optional authenticated HTTP API, Prometheus/OTLP observability, and OpenRaft cluster runtime are implemented. Distributed mode is not production-ready: the TCP transport uses a shared HMAC key without encryption or per-node identity, and cross-host, power-loss, long-duration, and expanded fault-injection validation remains outstanding. The pinned OpenRaft storage-v2 conformance suite now runs in CI on Linux and Windows. Linux CI now includes an independent-process quorum/failover/restart scenario. WAL backup and restore-by-opening-a-copy are available.

## Direction

- **Data model:** Labeled Property Graph
- **Language:** Rust
- **Primary architecture:** Embedded database library; no server process required
- **Optional deployment modes:** Separate HTTP server and experimental replicated cluster

## Development strategy

Applications can use AevDB directly through Rust APIs in the same process. The optional HTTP server and cluster crates are separate from the embedded engine. Cluster deployment is experimental and must remain isolated from production traffic until the documented distributed fault and security validation is complete.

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
- An optional Axum HTTP server with bearer authentication, reader/admin authorization, token rotation, request limits, rate limiting, JSONL audit logging, and read-only AevQL endpoints.
- Prometheus metrics, optional OpenTelemetry OTLP request metrics, and durable JSONL database event logging.
- An experimental OpenRaft runtime with durable Raft log storage, durable graph state machine, authenticated TCP peer RPC, chunked snapshot transfer, learner admission, joint-consensus voter changes, quorum writes, ReadIndex linearizable reads, and recovery lifecycle APIs.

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

GitHub Actions runs formatting, workspace tests, the release workload benchmark, and Clippy on Linux and Windows. Check the latest run before treating any change as validated. The in-process five-node scenario covers quorum replication, duplicate request IDs, network partition, learner admission and promotion, leader loss, snapshot catch-up, and durable restart. Linux CI additionally launches three independent processes to check quorum behavior, minority-write rejection, leader-process loss, failover, snapshot transfer, and restart recovery. CI success does not replace cross-host, power-loss, storage-device, or long-duration testing.

## Local CLI

No server process is needed. From the repository root:

```bash
cargo run -p aevdb-cli -- stats ./data/aevdb.wal
cargo run -p aevdb-cli -- checkpoint ./data/aevdb.wal
cargo run -p aevdb-cli -- backup ./data/aevdb.wal ./data/aevdb-backup.wal
```

## Documentation

- [Operations Guide](docs/OPERATIONS.md)
- [Cluster Operations and Limitations](docs/CLUSTER.md)
- [Validation Matrix](docs/VALIDATION.md)
- [HTTP API](docs/HTTP_API.md)
- [Observability](docs/OBSERVABILITY.md)
- [ADR 0001 — Raft Consensus Integration](docs/adr/0001-raft-consensus-integration.md)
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

The workspace declares Apache-2.0. See the [official Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0).


### Configuration and observability

The embedded API supports validated resource limits through `DatabaseConfig` and point-in-time diagnostics through `Database::stats()`. Optional `DatabaseEvent` callbacks report successful mutation commits, checkpoints, and backups. The optional HTTP server provides Prometheus metrics and OTLP request metrics; the Rust API also supports a durable JSONL event log. See [Observability](docs/OBSERVABILITY.md).


### AevQL and performance checks

AevDB includes an experimental, read-only AevQL subset and a repeatable release-mode workload benchmark. See [Operations](docs/OPERATIONS.md) for supported syntax, planner behavior, and benchmark invocation. The query language is not Cypher-compatible and is not yet a stable public contract.


### Optional HTTP server

A separate, optional HTTP process exposes authenticated health, statistics, and read-only AevQL endpoints. Embedded use remains serverless. See [HTTP API documentation](docs/HTTP_API.md) before enabling network access.


### Distributed replication status

The `aevdb-cluster` crate now contains an experimental OpenRaft runtime with durable log and graph state storage, authenticated peer RPC, snapshot transfer, and membership lifecycle APIs. It is not production-hardened. The shared HMAC key does not encrypt traffic or provide per-node identity; use only a trusted private network. See [Cluster operations and limitations](docs/CLUSTER.md) and [ADR 0001](docs/adr/0001-raft-consensus-integration.md).


### Observability

AevDB supports durable JSONL database events, authenticated Prometheus metrics, and optional OpenTelemetry OTLP request metrics. See [Observability](docs/OBSERVABILITY.md).


### Endurance and scale testing

The repository includes a configurable large-scale endurance workload and a scheduled GitHub Actions workflow. It builds a graph, continues mixed writes and indexed reads, checkpoints periodically, then reopens and validates the graph. The scheduled baseline has not yet completed; see [endurance workflow](.github/workflows/endurance.yml).


### Cluster prototype status

The cluster crate now contains the storage adapter, durable graph state machine, authenticated TCP peer transport, chunked snapshot transfer, and node/membership APIs. The runtime remains experimental pending passing CI and additional multi-process, cross-host, power-loss, and security validation. See [Cluster operations and limitations](docs/CLUSTER.md).
