# AevDB Architecture Overview

This is the current logical architecture. It describes implemented boundaries and planned extensions separately.

## Embedded data flow

Application -> AevDB Rust API -> Graph Operations -> Core Model.

For a single mutation, the database API validates the operation against the live graph, encodes the command, appends it to the WAL, waits for sync, and then applies the already-validated operation to the in-memory indexes. A write batch applies multiple operations to a cloned candidate graph, derives an ordered mutation list, appends that list as one WAL record, and then swaps the live graph. On open, the WAL is replayed to reconstruct the graph.

## Workspace boundaries

- aevdb-core: identifiers, values, node/edge records, validation, and model errors.
- aevdb-storage: generic append-only WAL, record sequence validation, CRC-32 verification, replay, incomplete-tail truncation, and basic WAL size/sequence diagnostics.
- aevdb-graph: deterministic in-memory graph state, CRUD, endpoint integrity, maintained label/relationship/adjacency indexes, exact-match node property indexes, edge lookup, and indexed bounded breadth-first traversal.
- aevdb: public embedded database facade, indexed read/traversal methods, point-in-time database statistics, command encoding/decoding, WAL replay, and durable mutation entry points.
- aevdb-server: optional Axum-based HTTP adapter with bearer authentication, health/stats/read-query endpoints, request-size limits, and timeout. It is a separate process and is not required by embedded applications.
- aevdb-cluster: isolated OpenRaft 0.10.2 integration boundary, versioned replicated-command envelope, and initial cluster configuration validation. Durable log storage, state machine, snapshots, and network transport remain unimplemented.

## Current persistence flow

1. Validate a single mutation against current graph state, or apply a batch to a cloned candidate graph.
2. Encode the command, or an ordered mutation list for a batch.
3. Append the payload with the next WAL sequence and checksum.
4. Sync the WAL before acknowledging success.
5. Apply the validated single mutation, or swap in the committed batch candidate.

During open, records are checksum-validated by the storage layer, decoded by the facade, and applied in sequence. Invalid commands or invalid graph state cause open to fail rather than silently skipping data.

## Known constraints

- An exclusive lock file prevents concurrent opens. A process crash may leave a stale lock file that must be removed manually after confirming the old process is no longer running.
- Manual checkpointing compacts the WAL to one graph snapshot; automatic/background scheduling is not implemented.
- The graph is held entirely in memory after replay.
- The write_batch API provides atomic replay by storing ordered mutations in one WAL record. Candidate cloning and diffing are O(graph size), but WAL write amplification is proportional to changed records.
- The traversal implementation uses maintained adjacency indexes. Property-value indexes and performance benchmarking remain outstanding.

## Future optional layers

- Indexes: additional range, composite, and edge-property lookup structures beyond the current exact-match node property indexes.
- Query: query planning and execution over stable graph APIs.
- Server/API adapter: the optional `aevdb-server` process accepts authenticated network requests and calls the same embedded database API. It does not own a separate graph/storage implementation.
- Cluster layer: `aevdb-cluster` currently defines the consensus boundary and command envelope only. A functioning cluster still needs durable Raft storage, idempotent state-machine apply, snapshot install/build, peer transport, membership operations, and fault testing.
- aevdb-cli: local statistics, checkpoint, and backup commands without a server process.
- Operations tooling: manual checkpointing and WAL backup/restore-by-open are implemented; diagnostics and optional server/cluster administration remain planned.

These layers must not force embedded users to run a server or connect to a network.

## Dependency direction

- Core types must not depend on storage, server, or cluster code.
- Storage remains generic and does not depend on graph model types.
- Graph operations depend on core types, not on network services.
- The embedded facade composes core, graph, and storage.
- Server code, when introduced, depends on the embedded database API.
- Consensus-specific types must not leak into the public graph model.

## Design constraints

- Keep persistent-format details behind the storage boundary.
- Avoid unbounded graph traversals.
- Keep network handling out of the storage engine.
- Make durability and consistency guarantees explicit.
- Test recovery and failure behavior, not only successful operations.
- Preserve a clean separation between the embedded engine and optional network services.

Record major decisions as numbered ADRs under docs/adr/. Each ADR should include context, options, decision, consequences, and status.
