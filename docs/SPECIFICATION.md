# AevDB — Initial Technical Specification

**Status:** Draft / design target  
**Language:** Rust  
**Data model:** Labeled Property Graph  
**Architecture goal:** Distributed

This document defines intended behavior. It does not claim that these features are implemented.

## 1. Goals

AevDB aims to provide an independent graph database with durable storage, graph traversal, indexes, a documented API, replication, cluster operations, backup, restore, and observability.

## 2. First milestone scope

The first milestone is a correct single-node graph database foundation. It will not attempt multi-node consensus, automatic failover, sharding, multi-region operation, or a production query language.

## 3. Data model

AevDB uses a directed labeled property graph.

A **node** has a database-assigned NodeId, zero or more labels, and named properties.

An **edge** has a database-assigned EdgeId, a source NodeId, a destination NodeId, one relationship type, and named properties. Edges are directed. Applications needing undirected relationships can traverse both directions or store reverse edges.

The logical property value model should support null, boolean, signed integer, floating-point number, UTF-8 string, byte string, array, and object with string keys. The persistent encoding must be versioned and benchmarked before being frozen.

## 4. Initial logical operations

- Create, read, update, and delete nodes.
- Create, read, update, and delete edges.
- Look up incoming and outgoing edges.
- Traverse from a node with direction, relationship-type, and depth constraints.
- Create and remove indexes.
- Read database metadata and health state.

Transaction and consistency behavior must be explicitly defined. The single-node release should provide atomic supported write batches before distributed writes are introduced.

## 5. Architecture

The intended layers are:
1. Core types: identifiers, values, graph records, errors, and shared contracts.
2. Storage: durable records, write-ahead log (WAL), checkpoints, and recovery.
3. Graph: node/edge operations and traversal.
4. Indexes: identifiers, labels, relationship types, and selected properties.
5. Query: parsing, planning, and execution, after the basic graph API.
6. Server/API: network listener, validation, authentication hooks, and API versioning.
7. Cluster: replication, membership, leader coordination, and later partitioning.
8. Operations: CLI, metrics, backup, restore, and diagnostics.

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

A distributed release must separately document replication acknowledgements, read consistency, leader changes, membership changes, and recovery from unavailable nodes. Single-node ACID behavior does not automatically provide distributed transactions.

## 8. Distributed architecture

Distributed operation is a long-term goal.

The initial proposal is a replicated log, a consensus protocol such as Raft, explicit cluster membership, and deterministic application of committed entries.

Raft is a candidate, not a final decision. Evaluate maintained Rust implementations, licensing, API stability, operational behavior, and testability. Do not implement consensus from scratch without dedicated review and fault-injection testing.

Sharding is deferred until replication and single-shard correctness are demonstrated.

## 9. API and query interface

The first external interface should be a versioned JSON-over-HTTP API. Its contract must specify schemas, errors, authentication, authorization, pagination, traversal limits, timeouts, request-size limits, and idempotency for retryable writes.

A native query language, tentatively named AevQL, is a future feature and must not block the initial graph API.

## 10. Security

Network-accessible releases require server-side authentication and authorization, safe secret handling, transport encryption support, bounded request sizes, traversal depth and execution time, and separation of administrative endpoints from ordinary data operations.

## 11. Operations

Planned capabilities include structured logs, distinct liveness and readiness endpoints, metrics for request latency/storage/recovery/replication, consistent backup and restore, startup configuration validation, graceful shutdown, and clear diagnostics.

## 12. Versioning and acceptance

Public APIs and persisted formats are versioned independently. Breaking changes require migration notes. Data-format changes require compatibility tests and a recovery plan.

A feature is complete only when it has unit tests, relevant integration and failure-path tests, documented guarantees and limitations, and benchmarks where performance-sensitive.

## 13. Open decisions

WAL encoding and checksum, page/segment layout, compaction, index implementation, transaction isolation, HTTP framework, consensus library, membership design, and backup format remain open until prototypes and measurements exist. Record consequential choices as Architecture Decision Records under docs/adr/.
