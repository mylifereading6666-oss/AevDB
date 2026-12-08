## 2026-12-08 (cluster persistence foundation)

- Added a durable append-only Raft journal with restart replay, logical truncate/purge, vote and commit metadata.
- Added immutable checksummed cluster snapshot files with membership metadata.
- Distributed replication remains unavailable until OpenRaft storage traits, atomic graph-state application, peer RPC, snapshot installation, and multi-process fault tests are complete.

## 2026-12-08 (observability and API security)

- Added a synchronously persisted JSONL database event sink.
- Added authenticated Prometheus metrics and optional OpenTelemetry OTLP request metrics.
- Added separate reader/admin roles, persisted SHA-256 reader-token rotation, per-token rate limiting, and synchronized JSONL HTTP audit records.
- Added administrator-only checkpoint and reader-token rotation endpoints.
- Expanded AevQL with directed edge matches, property projection, ordering, limits, and a basic cardinality estimate.

## 2026-12-08 (cluster foundation)

- Added an isolated OpenRaft 0.10.2 adapter crate with a versioned replicated-command envelope and initial odd-voter cluster configuration validation.
- Recorded the consensus integration ADR and the atomic graph-state/applied-index durability requirement.
- Distributed replication remains disabled until persistent Raft storage, state-machine integration, peer transport, snapshots, and multi-node fault tests are complete.

## 2026-12-08 (server milestone)

- Added an optional Axum HTTP process with bearer authentication, health/statistics/read-only query endpoints, request limits, and timeout.
- Kept the embedded Rust library independent of the server process.
- Added HTTP API setup, endpoint, and security documentation.

## 2026-12-08 (continued)

- Added a read-only AevQL subset with a basic property-index-aware query plan.
- Added a release-mode workload benchmark for batch writes, indexed lookup, bounded traversal, checkpoint, and reopen.
- Added deterministic torn-final-WAL-record tests across every truncation offset.
- Documented current query-language and durability-test limitations.


## 2026-12-08

- Added validated embedded database resource limits for traversal depth and write-batch mutation count.
- Added structured durability event callbacks for committed mutations, checkpoints, and backups.
- Extended Rust API statistics and CLI output with recovery, commit, checkpoint, and backup counters.
- Added tests for invalid configuration rejection, configured limits, event delivery, and observer panic isolation.

# Changelog

All notable changes to AevDB are recorded here. The project is pre-release and does not yet promise stable API or persisted-format compatibility.

## Unreleased

- Added the embedded Rust database facade.
- Added a labeled property graph model with validated nested values.
- Added in-memory node and edge operations, maintained adjacency/label/relationship indexes, exact-match node property indexes, and bounded breadth-first traversal.
- Persisted property-index definitions and retained them across atomic mutation batches and checkpoints.
- Added a checksummed append-only WAL with recovery, incomplete-tail truncation, and exclusive lock files.
- Added persisted insert, replace, and delete operations.
- Added consistent WAL backup; a backup can be restored by opening the copied WAL file.
- Added manual checkpointing and WAL compaction with recoverable snapshot rotation.
- Added a local CLI for database statistics, checkpointing, and backup.
- Added a Linux process-termination recovery test for committed WAL writes.
- Expanded CI coverage to Linux and Windows; both platforms pass formatting, tests, and Clippy.
- Added indexed read and traversal methods to the public embedded database API.
- Added explicit database close with final WAL sync and lock release.
- Added point-in-time graph and WAL diagnostics to the Rust API and CLI.
- Added a sustained batch/checkpoint/reopen integration workload.
- Added an operations guide covering backup, restore, locking, and recovery.
- Added atomic write batches stored as one ordered WAL mutation record; candidate graph cloning/diffing remains O(graph size).
- Added contributor and security guidance and an initial GitHub Actions quality workflow.
- Automatic checkpoint scheduling, advanced property indexes, a query language, optional server APIs, and distributed replication remain future work.
