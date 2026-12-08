# AevDB Architecture Overview

This is the current logical architecture. It describes implemented boundaries and planned extensions separately.

## Embedded data flow

Application -> AevDB Rust API -> Graph Operations -> Core Model.

For a single mutation, the database API applies the operation to a cloned candidate graph, encodes the command, appends it to the WAL, waits for sync, and only then replaces the live graph. A write batch applies multiple operations to a candidate graph and appends one full-graph snapshot record. On open, the WAL is replayed to reconstruct the graph.

## Workspace boundaries

- aevdb-core: identifiers, values, node/edge records, validation, and model errors.
- aevdb-storage: generic append-only WAL, record sequence validation, CRC-32 verification, replay, and incomplete-tail truncation.
- aevdb-graph: deterministic in-memory graph state, CRUD, endpoint integrity, maintained label/relationship/adjacency indexes, edge lookup, and indexed bounded breadth-first traversal.
- aevdb: public embedded database facade, command encoding/decoding, WAL replay, and durable mutation entry points.
- aevdb-server: future placeholder, intentionally excluded from the initial workspace.

## Current persistence flow

1. Validate and apply the requested operation to a cloned candidate graph.
2. Encode the operation as a versioned command payload.
3. Append the payload with the next WAL sequence and checksum.
4. Sync the WAL before acknowledging success.
5. Replace the in-memory graph with the candidate state.

During open, records are checksum-validated by the storage layer, decoded by the facade, and applied in sequence. Invalid commands or invalid graph state cause open to fail rather than silently skipping data.

## Known constraints

- An exclusive lock file prevents concurrent opens. A process crash may leave a stale lock file that must be removed manually after confirming the old process is no longer running.
- WAL records are replayed from the beginning; there is no checkpoint or compaction yet.
- The graph is held entirely in memory after replay.
- The write_batch API provides atomic replay of a batch by storing a complete graph snapshot in one WAL record. This has O(graph size) write amplification and is not a scalable transaction-log design.
- The traversal implementation uses maintained adjacency indexes. Property-value indexes and performance benchmarking remain outstanding.

## Future optional layers

- Indexes: maintained adjacency, label, relationship-type, and property lookup structures.
- Query: query planning and execution over stable graph APIs.
- Server/API adapter: accepts network requests and calls the same embedded database API.
- Cluster layer: coordinates replication and membership between database nodes.
- Operations tooling: backup, restore, diagnostics, and optional server/cluster administration.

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
