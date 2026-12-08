# AevDB Architecture Overview

This is the initial logical architecture. It describes intended boundaries, not completed modules.

## Initial embedded data flow

Application -> AevDB Rust API -> Graph Operations -> Indexes and Storage Interface -> WAL, data files, checkpoints, and recovery.

The application and database initially run in the same process. The embedded engine opens and manages local database files directly. No server process, HTTP listener, network connection, or external service is required.

## Initial workspace boundaries

- aevdb-core: shared identifiers, values, records, and errors.
- aevdb-storage: persistence implementation and recovery.
- aevdb-graph: graph operations and traversal.

The initial workspace should contain only crates required by the embedded engine. A future server crate may be kept separately as a placeholder, but it must not be a dependency of the core, storage, or graph crates and should not be part of the initial workspace build.

Query, index, CLI, server, and cluster crates should be added or split out when their interfaces are stable enough.

## Future optional layers

- Server/API adapter: accepts network requests and calls the same public graph/database interfaces used by embedded applications.
- Cluster layer: coordinates replication and membership between database nodes.
- Operations tooling: backup, restore, diagnostics, and optional server/cluster administration.

These layers must not force embedded users to run a server or connect to a network.

## Dependency direction

- Core types must not depend on storage, server, or cluster code.
- Storage may depend on core types.
- Graph operations may depend on core and storage abstractions.
- Embedded public APIs expose graph/database functionality without network assumptions.
- Server code, when introduced, may depend on the embedded database API.
- Consensus-specific types must not leak into the public graph model.

## Design constraints

- Keep persistent-format details behind the storage boundary.
- Avoid unbounded graph traversals.
- Keep network handling out of the storage engine.
- Make durability and consistency guarantees explicit.
- Test recovery and failure behavior, not only successful operations.
- Preserve a clean separation between the embedded engine and optional network services.

Record major decisions as numbered ADRs under docs/adr/. Each ADR should include context, options, decision, consequences, and status.
