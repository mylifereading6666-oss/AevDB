# AevDB Architecture Overview

This is the initial logical architecture. It describes intended boundaries, not completed modules.

## Request and data flow

Client -> HTTP API / Server -> Graph Operations -> Indexes and Storage Interface -> WAL, data files, checkpoints, and recovery.

A future distributed layer will add cluster membership and consensus/replicated-log coordination around the storage state machine.

## Initial workspace boundaries

- aevdb-core: shared identifiers, values, records, and errors.
- aevdb-storage: persistence implementation and recovery.
- aevdb-graph: graph operations and traversal.
- aevdb-server: future process entry point and network API.

Query, index, cluster, and CLI crates should be added when their interfaces are stable enough.

## Dependency direction

- Core types must not depend on storage, server, or cluster code.
- Storage may depend on core types.
- Graph operations may depend on core and storage abstractions.
- Server code may depend on graph and core APIs.
- Consensus-specific types must not leak into the public graph model.

## Design constraints

- Keep persistent-format details behind the storage boundary.
- Avoid unbounded graph traversals and API requests.
- Keep network handling out of the storage engine.
- Make durability and consistency guarantees explicit.
- Test recovery and failure behavior, not only successful operations.

Record major decisions as numbered ADRs under docs/adr/. Each ADR should include context, options, decision, consequences, and status.
