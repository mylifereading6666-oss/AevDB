# AevDB Development Roadmap

**Status:** Active implementation plan. Phases are milestones, not delivery-date promises. A phase is complete only when its acceptance criteria and tests pass in CI.

## Phase 0 — Repository foundation
- [x] Create the repository and record the technical direction.
- [x] Add workspace and crate skeletons.
- [x] Add formatting, lint, and CI configuration.
- [x] Add contribution and security-reporting guidance.

**Exit:** A clean checkout builds and CI runs reproducibly.

## Phase 1 — Core graph model
- [x] Define NodeId and EdgeId.
- [x] Define property values and validation.
- [x] Define node and edge records.
- [x] Define typed model and graph errors.
- [x] Add unit tests for graph invariants.

**Exit:** Core types are documented, deterministic, and tested without storage or network services. CI passed.

## Phase 2 — Embedded single-node persistence
- [x] Define the local database open/close lifecycle (close through normal ownership/drop).
- [x] Implement append-only WAL record encoding.
- [x] Implement append and sync semantics.
- [x] Implement startup replay and incomplete-tail truncation.
- [x] Add checksums and format versioning.
- [x] Implement manual checkpoints and WAL compaction using a durable snapshot record.
- [x] Test recovery after abrupt process termination following a synced write on Linux and Windows.
- [x] Add deterministic WAL torn-final-record fault injection at every truncation byte offset.
- [ ] Add power-loss fault-injection coverage against filesystem/device crash semantics (process termination, WAL truncation, and checksum corruption tests are not substitutes).
- [x] Add exclusive database-file locking (stale lock cleanup remains manual after a crash).

**Exit:** An application can open a local database without a server, and committed data survives restart under documented guarantees. Power-loss fault injection remains outstanding.

## Phase 3 — Graph operations and indexes
- [x] Implement in-memory node and edge CRUD.
- [x] Enforce edge endpoint integrity.
- [x] Implement incoming/outgoing adjacency lookup.
- [x] Implement bounded breadth-first traversal with direction and relationship filtering.
- [x] Add maintained label and relationship-type indexes.
- [x] Implement exact-match indexes for selected node properties.
- [ ] Evaluate range, composite, and edge-property indexes.
- [x] Add persistence integration tests for CRUD, property indexes, batches, checkpoint, backup, and reopen recovery.
- [x] Add a repeatable release-mode workload benchmark for batch writes, indexed lookup, traversal, checkpoint, and reopen.
- [ ] Run and publish long-duration and larger-scale benchmark baselines.

**Exit:** Integration tests cover mutations, index consistency, traversal, limits, and deletion.

## Phase 4 — Transactions
- [ ] Specify transaction semantics and isolation.
- [x] Implement atomic multi-operation write batches as one ordered WAL mutation record.
- [x] Define commit and durability acknowledgement for current WAL writes (sync before successful return).
- [ ] Specify isolation semantics beyond the current single-writer model.
- [x] Test that failed batch closures do not commit partial changes.
- [x] Test recovery after process termination following a synced write.
- [ ] Add fault injection for failures during an active commit.

**Exit:** Embedded transaction guarantees are explicit and verified. The ordered mutation-batch implementation is a prototype; isolation semantics and broader crash-fault tests remain outstanding.

## Phase 5 — Embedded query and developer API
- [x] Add an initial public Rust API for opening a local database and basic graph mutations.
- [ ] Stabilize public API and error contracts.
- [x] Add node/edge replacement operations.
- [x] Add indexed label/property reads, relationship-type lookup, and bounded traversal to the public API.
- [x] Add a read-only AevQL subset for labeled-node matches and equality predicates.
- [x] Add a basic planner that prefers an exact-match property index and otherwise uses the label index.
- [x] Extend AevQL with directed edge patterns, property projections, ordering, and limits.
- [x] Add candidate-cardinality estimates and select the lower-cost label/property index path for node matches.
- [ ] Add examples, API documentation, and compatibility tests.

**Exit:** Rust applications can use the database directly in-process without running a server.

## Phase 6 — Single-node operations and reliability
- [x] Add point-in-time graph/WAL statistics to the Rust API and CLI.
- [x] Add structured durability-event callbacks and recovery/commit/checkpoint/backup counters to the embedded API and CLI.
- [x] Add authenticated Prometheus metrics and optional OpenTelemetry OTLP request metrics.
- [x] Add a durable JSONL database event sink and persistent HTTP audit log.
- [x] Implement consistent WAL backup and restore by opening a copied WAL file.
- [x] Add explicit close with final WAL sync and lock release.
- [x] Add validated traversal-depth and write-batch operation limits before file creation and before WAL commit.
- [x] Add a local CLI for statistics, checkpointing, and backup.
- [x] Document database-file management and troubleshooting in the operations guide.
- [x] Add a repeatable 300-node/299-edge batch, checkpoint, and reopen integration workload.
- [x] Add a configurable 1,000–1,000,000-node endurance workload and weekly/manual CI workflow.
- [ ] Run and publish successful long-duration and larger-scale benchmark baselines.

**Exit:** A single-node embedded database can be inspected, backed up, restored, and diagnosed.

## Phase 7 — Optional server and network API
- [ ] Confirm the embedded engine's public interfaces are stable.
- [x] Design and implement an initial versioned JSON-over-HTTP read API.
- [x] Add a separate optional server process that calls the embedded engine.
- [x] Add bearer-token authentication, request-body/query limits, and request timeout.
- [x] Add reader/admin authorization, persisted reader-token rotation, per-token rate limiting, and synchronized JSONL audit records.
- [x] Add HTTP integration tests for role enforcement and token rotation.
- [ ] Add broader API integration coverage, including error paths, timeout behavior, and Prometheus exposition validation.

**Exit:** Network access is available as an optional deployment mode; embedded use still works without it.

## Phase 8 — Distributed consensus prototype
- [x] Record an ADR selecting an isolated OpenRaft integration boundary and documenting durability requirements.
- [x] Evaluate maintained Rust consensus libraries and pin OpenRaft 0.10.2 for the prototype adapter.
- [x] Define initial membership and failure assumptions (odd voter count, minimum three, stable node IDs).
- [x] Add a versioned replicated-command envelope and OpenRaft type configuration crate.
- [x] Add an append-only durable Raft command journal with logical truncation, purge, vote, and commit records.
- [x] Add immutable checksummed cluster snapshot files with membership metadata.
- [x] Implement the OpenRaft 0.10.2 durable log storage adapter.
- [x] Implement a durable graph state machine with idempotent request handling and atomic applied-index persistence.
- [x] Implement authenticated bounded TCP peer RPC for voting, append, snapshots, and transfer-leader operations.
- [x] Implement chunked checksummed snapshot transfer and restore.
- [x] Add node bootstrap, quorum writes, ReadIndex reads, learner admission, joint-consensus voter changes, recovery waiting, and graceful shutdown.
- [x] Add a multi-node TCP integration scenario for partition, quorum safety, duplicate requests, learner promotion, leader loss, snapshot catch-up, and restart recovery.
- [ ] Add OpenRaft storage-conformance suites and multi-process fault-injection tests.

**Exit:** The prototype demonstrates safe commitment and recovery under documented failures.

## Phase 9 — Distributed beta and future partitioning
- [x] Integrate the replicated log and graph state machine behind the optional cluster crate.
- [x] Implement learner admission and joint-consensus voter changes.
- [x] Define quorum-confirmed writes, ReadIndex linearizable reads, and follower-local diagnostic reads.
- [x] Add peer transport counters and cluster operational guidance.
- [ ] Obtain passing Linux and Windows CI for the complete multi-node scenario.
- [ ] Add separate-process and cross-host tests for leader/follower loss, partitions, restart/rejoin, and snapshot catch-up.
- [ ] Add power-loss and storage-device fault testing.
- [ ] Complete transport security review, including TLS, per-node identity, and key rotation.
- [ ] Evaluate partitioning only against demonstrated workloads.

**Exit:** Distributed guarantees are tested and documented. Sharding is introduced only when benchmarks and operational evidence justify it.

## Release discipline

Each milestone requires a reviewed design or ADR where appropriate, tests proving acceptance criteria, updated user/operator documentation, and a changelog entry describing behavior and limitations. Scaffolding alone does not complete a phase.
