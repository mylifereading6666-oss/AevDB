# AevDB Operations Guide

This guide applies to the current embedded, single-process prototype. It is not a production operations manual.

## Runtime model

- AevDB runs inside the Rust application; no AevDB server is required.
- Only one process may open a database path at a time.
- The database is a WAL file plus a temporary `.lock` sidecar while open.
- Successful mutation calls sync their WAL record before returning.
- Graph data and indexes are reconstructed in memory when the database opens.

## Inspect a database

Run from the repository root:

```bash
cargo run -p aevdb-cli -- stats ./data/aevdb.wal
```

The command reports node and edge counts, property-index count, WAL file size, next WAL sequence, health, recovered/committed WAL record counts, checkpoint count, and backup count.

The Rust API exposes the same point-in-time information:

```rust
let stats = db.stats()?;
println!("nodes: {}", stats.node_count);
println!("edges: {}", stats.edge_count);
println!("WAL bytes: {}", stats.wal_bytes);
println!("Recovered WAL records: {}", stats.recovered_wal_records);
println!("Committed WAL records: {}", stats.committed_wal_records);
println!("Checkpoints: {}", stats.checkpoint_count);
println!("Backups: {}", stats.backup_count);
```

These counters are point-in-time diagnostics. The Rust API also exposes `DatabaseEvent` callbacks for successful mutation commits, checkpoints, and backups. Callbacks run synchronously; observer panics are contained so they cannot interrupt a committed operation. A durable JSONL event sink, authenticated Prometheus metrics, and optional OTLP HTTP-server request metrics are available; see [Observability](OBSERVABILITY.md).

## AevQL read queries

The current read-only AevQL subset supports a labeled node match and an optional equality predicate:

```rust
let rows = db.execute_aevql(
    r#"MATCH (n:Person) WHERE n.status = "active" RETURN n"#
)?;
for node in rows {
    println!("node id: {}", node.id().0);
}
```

When an exact-match property index exists for the predicate, the planner uses it and filters by label. Otherwise it scans the label index. Unsupported clauses fail with a parse error; writes, edge patterns, ordering, projections, and cost-based planning are not implemented.

## Repeatable workload benchmark

Run the release-mode benchmark from the repository root:

```bash
cargo run --release -p aevdb --example workload_benchmark -- 10000
```

The optional argument is the node count (2–49,999). The workload creates a chain graph in one batch and reports batch-write, indexed-lookup, bounded-traversal, checkpoint, and reopen timings. Results depend on hardware, filesystem, and build environment; do not compare runs across different environments as if they were controlled measurements.

## Checkpoint

A checkpoint replaces the current WAL with a durable snapshot of the current graph:

```bash
cargo run -p aevdb-cli -- checkpoint ./data/aevdb.wal
```

Checkpointing is manual. Schedule it from the application/operator workflow only when the database is not being accessed by another process. The exclusive lock enforces this restriction. Keep a verified backup before maintenance on data that matters.

## Backup and restore

Create a backup at a destination that does not already exist:

```bash
cargo run -p aevdb-cli -- backup ./data/aevdb.wal ./backups/aevdb-copy.wal
```

The command opens the source under the exclusive lock, syncs it, and copies the WAL to a new destination. To validate a backup, open the copied file as a separate database after the source database has been closed:

```bash
cargo run -p aevdb-cli -- stats ./backups/aevdb-copy.wal
```

Do not overwrite an existing backup in place. Use a new destination name and retain older known-good copies according to your own retention policy. Backup retention and automated scheduling are not implemented.

## Optional HTTP server

See [HTTP API](HTTP_API.md) for environment variables, authentication, endpoints, limits, and deployment constraints. The server is not required for embedded use and binds to `127.0.0.1:8787` by default.

## Experimental distributed cluster

Distributed operation is opt-in through the `aevdb-cluster` crate and is not covered by the single-process commands above. Before operating a cluster, read [Cluster Operations and Limitations](CLUSTER.md) and the [Validation Matrix](VALIDATION.md). The current peer transport uses a shared HMAC key without encryption or per-node identity. Use only a trusted private network. The process-level recovery test documents the stale-lock cleanup requirement: after confirming a crashed process has exited, remove only that process's stale `.lock` sidecars before reopening its WALs. Never remove a lock while its owner may still be running.

## Shutdown

Prefer an explicit close when the application controls the database lifecycle:

```rust
db.close()?;
```

This performs a final WAL sync and releases the lock. Dropping the database handle also closes the file and releases the lock, but does not return a sync error to the caller.

## Troubleshooting

### Database is already open

A second process or second handle cannot open the same WAL path. Close the existing handle/process first.

If the application previously crashed, a stale `.lock` file may remain. First verify that the process that owned the database has fully stopped. Only then remove the matching `.lock` sidecar and reopen the database. Never delete a lock file to bypass an active writer.

### Database reports an invalid header, unsupported version, or checksum mismatch

Do not delete or rewrite the WAL. Preserve a copy of the file and investigate the error. These errors can indicate an unsupported format or data corruption. The current prototype does not include an automatic repair tool.

### The WAL is growing

Use the manual checkpoint command after making a backup. Automatic checkpoint scheduling, retention, and configurable thresholds are not implemented.

### The process exits unexpectedly

After confirming the previous process has stopped, handle any stale lock as described above. Reopen the database and inspect it. The test suite covers abrupt process termination after a synced write on Linux and Windows, plus truncation of the final WAL record at every byte offset. These tests do not prove survival of every hardware, filesystem, device-cache, or power-loss failure.

## Current operational limitations

- No background checkpoint worker or backup scheduler.
- No automatic alerting integration or production-certified cluster telemetry backend.
- AevQL is read-only and limited to labeled-node matching plus one equality predicate.
- Benchmark timings are developer measurements; no long-duration or cross-hardware baseline has been certified.
- No automatic stale-lock reclamation.
- No online backup while another process owns the database.
- No automatic corruption repair.
- No production durability certification or power-loss fault-injection results.


## Endurance workload

Run the large-scale endurance test from a clean checkout:

```bash
cargo run --release -p aevdb --example endurance_benchmark -- 100000 300
```

The first argument is the initial node count (1,000–1,000,000); the second is the endurance duration in seconds (1–86,400). The workload creates a linked graph, performs additional durable node/edge writes and indexed lookups, checkpoints periodically, then reopens and verifies graph counts. Results are hardware- and filesystem-dependent. The weekly GitHub Actions workflow runs the default 100,000-node, 300-second profile; review the run artifact/log before treating a baseline as accepted.

## Crash-consistency limits

The CI suite includes abrupt child-process termination after a synced commit, incomplete-tail truncation, checksum-corruption rejection, and interrupted checkpoint-rotation recovery. These validate process-crash recovery and selected filesystem states. They do not prove survival of physical power loss, controller-cache loss, filesystem journal failure, or lying device flushes. Those require dedicated VM/device fault-injection runs and repeated recovery validation on the target filesystem and hardware.
