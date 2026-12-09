# AevDB — Technical Specification

**Status:** Draft / active implementation  
**Language:** Rust  
**Data model:** Labeled Property Graph  
**Initial architecture:** Embedded, single-node database  
**Long-term goal:** Optional server access and distributed operation

This document distinguishes current implementation from design targets. A feature is not considered complete merely because it is described here.

## 1. Goals

AevDB aims to provide an independent graph database with a Rust library interface, durable local storage, graph traversal, indexes, transactions, backup, restore, and observability. Network access and distributed replication are later, optional capabilities.

## 2. Initial execution model

The first product is an embedded, single-node graph database. An application calls AevDB through Rust APIs in the same process. AevDB manages its local data files without requiring a separate server process, HTTP listener, network connection, cloud service, or external database.

The current implementation has a public Rust facade, in-memory graph state, and a checksummed append-only WAL. It replays WAL commands on open. It is an early prototype and is not production-ready.

## 3. Data model

AevDB uses a directed labeled property graph.

A **node** has a unique NodeId within its database, zero or more labels, and named properties. The current API requires the application to supply the identifier; automatic ID allocation is a future API feature.

An **edge** has a unique EdgeId within its database, a source NodeId, a destination NodeId, one relationship type, and named properties. The current API requires the application to supply the identifier. Edges are directed. Applications needing undirected relationships can traverse both directions or store reverse edges.

The logical property value model supports null, boolean, signed integer, finite floating-point number, UTF-8 string, byte string, array, and object with string keys. Property maps are ordered by key for deterministic encoding.

## 4. Current implementation

- Core NodeId and EdgeId types.
- Node and edge records with labels, relationship type, and validated property values.
- In-memory graph insertion, lookup, node replacement, deletion, maintained label/relationship/adjacency indexes, incoming/outgoing edge lookup, and bounded breadth-first traversal.
- Edge endpoint validation and cascading removal of incident edges when a node is deleted.
- Generic append-only WAL with versioned header, sequential records, CRC-32 checksums, sync-before-acknowledgement, replay, and incomplete-tail truncation.
- Embedded database API that replays graph mutation commands from the WAL on open.
- WAL backup to a new destination file; the backup can be restored by opening it as a database.
- Point-in-time operational statistics for graph counts, property-index count, WAL bytes, next WAL sequence, health state, recovered/committed WAL records, checkpoints, and backups.
- A first read-only AevQL subset: `MATCH (n:Label) [WHERE n.property = literal] RETURN n`. The planner uses an exact-match node-property index when available, otherwise the label index.
- Validated `DatabaseConfig` limits for traversal depth and write-batch operation count; invalid settings are rejected before database files are created.
- Structured durability events (`MutationCommitted`, `CheckpointCompleted`, `BackupCompleted`) delivered to an optional in-process callback. Observer panics are isolated from database commits.

Current limitations:
- Single-writer assumption enforced by an exclusive lock file. A process crash can leave a stale lock file that requires manual cleanup after verifying the process has stopped.
- All graph records are reconstructed in memory.
- Checkpointing and WAL compaction are manual; no background scheduling or retention policy exists.
- Backup copies the full WAL and does not reduce its size.
- Atomic multi-operation write batches are implemented as one WAL record containing ordered graph mutations. The current implementation clones and diffs the graph (O(graph size) CPU/memory), while WAL payload size is proportional to changed records. Batches remain single-writer and are limited by the WAL record maximum.
- Exact-match indexes for selected node properties are maintained in memory and persisted as index definitions in WAL commands. Range, composite, and edge-property indexes are not implemented.
- No scheduled or incremental backup management, complete query language, or production-ready distributed deployment. The optional HTTP adapter exposes health, stats, and read-only AevQL endpoints with bearer authentication, reader/admin authorization, token rotation, rate limiting, request bounds, and JSONL audit records. AevQL is experimental and not Cypher-compatible. Prometheus metrics, optional OTLP request metrics, and durable JSONL database events are implemented. A full WAL copy can be made and opened as a restored database. The OpenRaft cluster runtime is implemented as an experimental prototype; its limits are described in Section 9.
- Linux and Windows tests verify recovery after abrupt process termination following a synced write. Deterministic tests truncate the final WAL record at every byte offset and verify recovery to the last complete record. Actual power-loss/device-cache fault injection remains outstanding.

## 5. Initial logical operations

The planned API includes:
- Open and close a local database.
- Create, read, update, and delete nodes.
- Create, read, update, and delete edges.
- Look up incoming and outgoing edges.
- Traverse from a node with direction, relationship-type, and depth constraints.
- Create and remove indexes.
- Read database metadata and health state.

The current public API implements open, explicit close, insert and replace nodes/edges, remove nodes/edges, indexed label/property reads, relationship-type lookup, bounded traversal, atomic write batches, checkpointing, backup, and sync. A query language and additional administrative operations remain planned.

## 6. Architecture

1. Core types: identifiers, values, graph records, errors, and shared contracts.
2. Storage: durable WAL records, checkpoints, and recovery.
3. Graph: node/edge operations and traversal.
4. Indexes: identifiers, labels, relationship types, and selected properties.
5. Embedded API: stable Rust interfaces for applications in the same process.
6. Query: parsing, planning, and execution after the basic graph API.
7. Server/API adapter: optional network listener, validation, authentication hooks, and API versioning.
8. Cluster: optional replication, membership, leader coordination, and later partitioning.
9. Operations: CLI, metrics, backup, restore, and diagnostics.

## 7. Storage and durability

The current WAL format begins with an 8-byte magic value and a 32-bit little-endian format version. Each record contains a 32-bit payload length, 64-bit sequence number, 32-bit CRC-32 checksum, and payload. Integers are little-endian. The checksum covers the sequence number and payload.

The current maximum WAL payload is 64 MiB. The implementation syncs the appended record before acknowledging a successful append. Manual checkpointing replaces the WAL with one snapshot command at sequence 1, then continues subsequent appends at sequence 2. Rotation writes and syncs a temporary WAL, retains the previous WAL during replacement, and restores it on open if rotation was interrupted before the new path was installed. On open, it replays sequential records. An incomplete final record is truncated to the last complete record; a complete record with an invalid checksum or invalid sequence is reported as corruption.

This is an initial format and must be treated as experimental until cross-platform rotation tests, compatibility tests, and process-kill fault-injection tests are complete. Exclusive lock-file creation is implemented, but stale lock cleanup after a process crash is manual. Parent-directory syncing is currently performed on Unix platforms. CRC-32 detects accidental corruption; it is not a cryptographic authenticity mechanism.

## 8. Transactions and consistency

The single-node milestone must define transaction boundaries, atomicity, isolation level, commit and durability semantics, and behavior after process termination during a write.

Individual mutations are appended and synced. The current write_batch API applies changes to a candidate graph, derives an ordered mutation list, and commits that list as one WAL record. A failed closure does not modify the live graph, and replay applies the batch atomically. Candidate cloning and diffing are O(graph size) CPU/memory; WAL write amplification is proportional to changed records. The single-writer lock serializes database access; configurable isolation levels are not implemented. An I/O error during commit can have an uncertain outcome and requires reopening the database to determine the recovered state. A later distributed release must separately document replication acknowledgements, read consistency, leader changes, membership changes, and recovery from unavailable nodes.

## 9. Optional server and distributed architecture

A separate server process is not required to use the initial database. The embedded engine must remain independent of network protocols and server lifecycle.

An initial optional server adapter is implemented as a separate `aevdb-server` binary. It exposes versioned JSON-over-HTTP health, stats, and read-only AevQL endpoints. It requires a bearer token, enforces request-size and query-text limits, and applies a request timeout. It binds to loopback by default. TLS must be terminated by a trusted reverse proxy. Fine-grained authorization, token rotation, rate limiting, persistent audit logs, write endpoints, pagination, and stable API compatibility guarantees remain outstanding.

Distributed operation is implemented as an experimental optional runtime in the isolated `aevdb-cluster` crate, selected by ADR 0001 and pinned to OpenRaft 0.10.2. The crate now includes the durable `RaftLogStorage` adapter, a graph state machine that persists each mutation and applied log position in one WAL record, authenticated bounded TCP peer RPC, chunked checksummed snapshot transfer and restore, bootstrap, learner admission, joint-consensus voter changes, quorum-confirmed writes, ReadIndex linearizable reads, recovery waiting, and graceful shutdown. A five-node TCP integration scenario covers initial voters, learner promotion, duplicate request IDs, a network partition, leader loss, snapshot catch-up, and durable restart. Keep distributed mode opt-in and experimental until Linux/Windows CI passes the full scenario, OpenRaft storage-conformance tests exist, and separate-process/cross-host, power-loss, disk-corruption, long-duration, and security tests are complete. The current shared-key HMAC transport provides integrity but no encryption or per-node identity; it has no TLS or automated key rotation. Do not expose it to untrusted networks. Sharding is deferred until replication and single-shard correctness are demonstrated.

## 10. Security

The embedded library must validate inputs and protect database-file integrity. The optional HTTP server provides bearer authentication, role checks, token rotation, rate limits, bounded requests, and audit records; TLS must be terminated by a trusted reverse proxy. The experimental cluster transport uses a shared HMAC key and does not encrypt traffic, provide per-node cryptographic identity, or rotate keys automatically. Use it only on a trusted private network until TLS, per-node identity, key provisioning/rotation, and a security review are complete.

## 11. Operations

The local CLI provides database statistics, checkpointing, and WAL backup. The embedded API and optional server provide operational statistics, durable JSONL events, Prometheus metrics, and optional OTLP request metrics. The cluster peer server exposes transport counters for accepted connections, authenticated/rejected frames, Raft RPCs, snapshot transfers, and handler errors. Backup scheduling/retention, restore-to-location tooling, storage-device crash testing, and distributed runbooks remain outstanding.

## 12. Versioning and acceptance

Public Rust APIs and persisted formats are versioned independently. Breaking changes require migration notes. Data-format changes require compatibility tests and a recovery plan.

A feature is complete only when it has unit tests, relevant integration and failure-path tests, documented guarantees and limitations, and benchmarks where performance-sensitive.

## 13. Open decisions

automatic checkpoint scheduling, stale lock recovery, transaction isolation, range/composite/edge property-index designs, Rust API ergonomics, power-loss semantics, cluster TLS and per-node identity, key rotation, multi-process fault testing, and backup management remain open until prototypes and measurements exist. Record consequential choices as Architecture Decision Records under docs/adr/.
