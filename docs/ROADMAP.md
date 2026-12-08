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

**Exit:** Core types are documented, deterministic, and tested without storage.

## Phase 2 — Single-node persistence
- [ ] Prototype WAL record encoding.
- [ ] Implement append and flush semantics.
- [ ] Implement startup recovery.
- [ ] Add checksums and format versioning.
- [ ] Implement checkpoints.
- [ ] Test incomplete writes, corruption, and restart recovery.

**Exit:** Committed data survives restart and crash-recovery tests prove documented guarantees.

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

**Exit:** Transaction guarantees are explicit and verified.

## Phase 5 — Query and API
- [ ] Publish a versioned API schema.
- [ ] Implement JSON-over-HTTP graph endpoints.
- [ ] Add validation, pagination, and resource limits.
- [ ] Add authentication and authorization.
- [ ] Add API integration tests and examples.
- [ ] Evaluate AevQL separately.

**Exit:** Clients can use documented graph operations safely.

## Phase 6 — Operations and reliability
- [ ] Add structured logs and metrics.
- [ ] Separate liveness and readiness.
- [ ] Add graceful shutdown.
- [ ] Implement consistent backup and restore.
- [ ] Document configuration and troubleshooting.
- [ ] Run sustained workload and recovery tests.

**Exit:** Operators can inspect, back up, restore, and diagnose a single-node instance.

## Phase 7 — Replication research
- [ ] Write an ADR comparing consensus options.
- [ ] Evaluate maintained Rust consensus libraries.
- [ ] Define membership and failure assumptions.
- [ ] Build a multi-process prototype.
- [ ] Add deterministic state-machine and fault-injection tests.

**Exit:** The prototype demonstrates safe commitment and recovery under documented failures.

## Phase 8 — Distributed beta
- [ ] Integrate replicated log.
- [ ] Implement safe membership changes.
- [ ] Define read consistency modes.
- [ ] Add replication metrics and runbooks.
- [ ] Test node failures and network partitions.

**Exit:** Replication and recovery guarantees are tested and documented.

## Phase 9 — Sharding and production hardening
- [ ] Evaluate partitioning against real workloads.
- [ ] Define routing and rebalancing.
- [ ] Specify cross-partition query behavior.
- [ ] Perform security review and load testing.
- [ ] Publish compatibility and upgrade policies.

**Exit:** Sharding is introduced only when benchmarks and operational evidence justify it.

## Release discipline

Each milestone requires a reviewed design or ADR where appropriate, tests proving acceptance criteria, updated user/operator documentation, and a changelog entry describing behavior and limitations. Scaffolding alone does not complete a phase.
