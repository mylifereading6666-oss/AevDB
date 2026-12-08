# AevDB Development Roadmap

**Status:** Initial plan. Phases are milestones, not delivery-date promises. A phase is complete only when its acceptance criteria and tests pass.

## Phase 0 — Repository foundation
- [x] Create the repository and record the technical direction.
- [ ] Add workspace and crate skeletons.
- [ ] Add formatting, lint, and CI configuration.
- [ ] Add contribution and security-reporting guidance.

**Exit:** A clean checkout builds and CI runs reproducibly.

## Phase 1 — Core graph model
- [ ] Define NodeId and EdgeId.
- [ ] Define property values and validation.
- [ ] Define node and edge records.
- [ ] Define typed errors and API contracts.
- [ ] Add unit tests for graph invariants.

**Exit:** Core types are documented, deterministic, and tested without storage or network services.

## Phase 2 — Embedded single-node persistence
- [ ] Define the local database open/close lifecycle.
- [ ] Prototype WAL record encoding.
- [ ] Implement append and flush semantics.
- [ ] Implement startup recovery.
- [ ] Add checksums and format versioning.
- [ ] Implement checkpoints.
- [ ] Test incomplete writes, corruption, and restart recovery.

**Exit:** An application can open a local database without a server, and committed data survives restart under documented guarantees.

## Phase 3 — Graph operations and indexes
- [ ] Implement node and edge CRUD.
- [ ] Enforce edge endpoint integrity.
- [ ] Implement incoming/outgoing adjacency lookup.
- [ ] Add label and relationship-type indexes.
- [ ] Evaluate selected property indexes.
- [ ] Implement bounded traversal.

**Exit:** Integration tests cover mutations, index consistency, traversal, limits, and deletion.

## Phase 4 — Transactions
- [ ] Specify transaction semantics and isolation.
- [ ] Implement atomic write batches.
- [ ] Define commit and durability acknowledgement.
- [ ] Add rollback and crash-interruption tests.

**Exit:** Embedded transaction guarantees are explicit and verified.

## Phase 5 — Embedded query and developer API
- [ ] Stabilize the public Rust API for opening and closing databases.
- [ ] Provide documented local graph operations.
- [ ] Evaluate query planning and AevQL separately.
- [ ] Add examples and API compatibility tests.

**Exit:** Rust applications can use the database directly in-process without running a server.

## Phase 6 — Single-node operations and reliability
- [ ] Add structured logs and storage/recovery metrics.
- [ ] Implement consistent backup and restore.
- [ ] Add graceful close and configuration validation.
- [ ] Document database-file management and troubleshooting.
- [ ] Run sustained workload and recovery tests.

**Exit:** A single-node embedded database can be inspected, backed up, restored, and diagnosed.

## Phase 7 — Optional server and network API
- [ ] Confirm the embedded engine's public interfaces are stable.
- [ ] Design a versioned JSON-over-HTTP API.
- [ ] Add a separate server process that calls the embedded engine.
- [ ] Add authentication, authorization, request limits, and timeouts.
- [ ] Add API integration tests and examples.

**Exit:** Network access is available as an optional deployment mode; embedded use still works without it.

## Phase 8 — Replication research
- [ ] Write an ADR comparing consensus options.
- [ ] Evaluate maintained Rust consensus libraries.
- [ ] Define membership and failure assumptions.
- [ ] Build a multi-process prototype.
- [ ] Add deterministic state-machine and fault-injection tests.

**Exit:** The prototype demonstrates safe commitment and recovery under documented failures.

## Phase 9 — Distributed beta and future partitioning
- [ ] Integrate replicated log.
- [ ] Implement safe membership changes.
- [ ] Define read consistency modes.
- [ ] Add replication metrics and runbooks.
- [ ] Test node failures and network partitions.
- [ ] Evaluate partitioning only against demonstrated workloads.

**Exit:** Distributed guarantees are tested and documented. Sharding is introduced only when benchmarks and operational evidence justify it.

## Release discipline

Each milestone requires a reviewed design or ADR where appropriate, tests proving acceptance criteria, updated user/operator documentation, and a changelog entry describing behavior and limitations. Scaffolding alone does not complete a phase.
