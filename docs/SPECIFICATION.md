# AevDB — Initial Technical Specification

**Status:** Draft / design target  
**Language:** Rust  
**Data model:** Labeled Property Graph  
**Initial architecture:** Embedded, single-node database  
**Long-term goal:** Optional server access and distributed operation

This document defines intended behavior. It does not claim that these features are implemented.

## 1. Goals

AevDB aims to provide an independent graph database with a Rust library interface, durable local storage, graph traversal, indexes, transactions, backup, restore, and observability. Network access and distributed replication are later, optional capabilities.

## 2. First milestone scope

The first milestone is an embedded, single-node graph database. An application will call the database through Rust APIs in the same process. AevDB will manage its local database files without requiring a separate server process, HTTP listener, network connection, cloud service, or external database.

The first milestone will not attempt multi-node consensus, automatic failover, sharding, multi-region operation, or a production network query service.

## 3. Data model

AevDB uses a directed labeled property graph.

A **node** has a database-assigned NodeId, zero or more labels, and named properties.

An **edge** has a database-assigned EdgeId, a source NodeId, a destination NodeId, one relationship type, and named properties. Edges are directed. Applications needing undirected relationships can traverse both directions or store reverse edges.

The logical property value model should support null, boolean, signed integer, floating-point number, UTF-8 string, byte string, array, and object with string keys. The persistent encoding must be versioned and benchmarked before being frozen.

## 4. Initial logical operations

- Open and close a local database.
- Create, read, update, and delete nodes.
- Create, read, update, and delete edges.
- Look up incoming and outgoing edges.
- Traverse from a node with direction, relationship-type, and depth constraints.
- Create and remove indexes.
- Read database metadata and health state.

The initial public interface should be a Rust library API. Transaction and consistency behavior must be explicitly defined. The single-node release should provide atomic supported write batches before distributed writes are introduced.

## 5. Architecture

The intended layers are:
1. Core types: identifiers, values, graph records, errors, and shared contracts.
2. Storage: durable records, write-ahead log (WAL), checkpoints, and recovery.
3. Graph: node/edge operations and traversal.
4. Indexes: identifiers, labels, relationship types, and selected properties.
5. Query: parsing, planning, and execution, after the basic graph API.
6. Embedded API: stable Rust interfaces for applications in the same process.
7. Server/API adapter: optional network listener, validation, authentication hooks, and API versioning, added only after the embedded engine is reliable.
8. Cluster: optional replication, membership, leader coordination, and later partitioning.
9. Operations: CLI, metrics, backup, restore, and diagnostics.

The initial Rust workspace starts with fewer crates. More crates should be split out only when interfaces are stable and separation has a clear maintenance benefit.

## 6. Storage and durability

The first implementation should use a single-node append-oriented design with a WAL.

Required properties:
- A write is acknowledged only after its configured durability condition is met.
- WAL records contain metadata sufficient to detect incomplete or corrupt records.
- Startup recovery replays valid committed operations and handles an incomplete tail safely.
- Checkpoints bound recovery time.
- File format versions are explicit.
- Corruption produces a clear error; recovery must not silently discard arbitrary data.

Prototype and benchmark the storage design before choosing page layout, compression, or a custom index format. Keep the storage abstraction narrow.

## 7. Transactions and consistency

The single-node milestone must define transaction boundaries, atomicity, isolation level, commit and durability semantics, and behavior after process termination during a write.

A later distributed release must separately document replication acknowledgements, read consistency, leader changes, membership changes, and recovery from unavailable nodes. Single-node ACID behavior does not automatically provide distributed transactions.

## 8. Optional server and distributed architecture

A separate server process is not required to use the initial database. The embedded engine must remain independent of network protocols and server lifecycle.

After the single-node engine has passed its correctness, durability, recovery, and operational acceptance tests, AevDB may add a server adapter. The first external interface may be a versioned JSON-over-HTTP API. Its contract must specify schemas, errors, authentication, authorization, pagination, traversal limits, timeouts, request-size limits, and idempotency for retryable writes.

Distributed operation is a long-term goal, not part of the initial embedded release. The initial proposal is a replicated log, a consensus protocol such as Raft, explicit cluster membership, and deterministic application of committed entries.

Raft is a candidate, not a final decision. Evaluate maintained Rust implementations, licensing, API stability, operational behavior, and testability. Do not implement consensus from scratch without dedicated review and fault-injection testing.

Sharding is deferred until replication and single-shard correctness are demonstrated.

## 9. Query interface

A native query language, tentatively named AevQL, is a future feature and must not block the initial graph API. The first query interface may be a Rust API for local use; a network query endpoint is a later server feature.

## 10. Security

The embedded library must validate inputs and protect database-file integrity. Network-accessible releases additionally require server-side authentication and authorization, safe secret handling, transport encryption support, bounded request sizes, traversal depth and execution time, and separation of administrative endpoints from ordinary data operations.

## 11. Operations

Planned capabilities include structured logs, metrics for storage and recovery, consistent backup and restore, startup configuration validation, graceful database close, and clear diagnostics. Server-specific liveness/readiness endpoints and network metrics apply only if a server component is introduced.

## 12. Versioning and acceptance

Public Rust APIs and persisted formats are versioned independently. Breaking changes require migration notes. Data-format changes require compatibility tests and a recovery plan.

A feature is complete only when it has unit tests, relevant integration and failure-path tests, documented guarantees and limitations, and benchmarks where performance-sensitive.

## 13. Open decisions

WAL encoding and checksum, page/segment layout, compaction, index implementation, transaction isolation, Rust API ergonomics, server framework, consensus library, membership design, and backup format remain open until prototypes and measurements exist. Record consequential choices as Architecture Decision Records under docs/adr/.
