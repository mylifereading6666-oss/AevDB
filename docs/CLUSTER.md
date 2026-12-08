# AevDB Cluster Persistence Foundation

This document records the current state of the distributed prototype. It is not a declaration that AevDB is already a distributed database.

## Implemented persistence primitives

The isolated `aevdb-cluster` crate currently contains:

- A versioned, size-validated replicated command envelope.
- Initial cluster configuration validation (odd voter count, at least three members, unique non-zero IDs, timing checks).
- An append-only durable journal for Raft command entries, vote metadata, commit index, logical truncation, and purge operations.
- An authenticated, length-bounded peer frame codec with HMAC-SHA256 integrity checks, protocol versioning, request IDs, vote/append message envelopes, and chunked snapshot message envelopes. This is a wire-protocol primitive, not yet connected to OpenRaft's `RaftNetworkFactory`.
- Recovery of the logical Raft journal by replaying its own checksummed AevDB storage WAL.
- Immutable snapshot files with a magic header, bounded payload size, SHA-256 checksum, membership metadata, and atomic creation.
- Tests for journal restart recovery, index gaps, committed-entry truncation rejection, snapshot recovery, and snapshot corruption detection.

The journal represents truncation and purge as new journal records instead of physically rewriting earlier records. This preserves a deterministic append-only recovery history. The peer frame codec authenticates serialized envelopes and rejects oversized frames before allocation; it does not itself open sockets, negotiate peers, or run a Raft node.

## Not yet a working Raft node

The following work is still required before a cluster can start or replicate graph data:

1. Implement the exact OpenRaft 0.10.2 `RaftLogStorage` and `RaftStateMachine` traits over the persistence primitives.
2. Implement durable vote/term/membership state with OpenRaft-compatible types and storage-conformance tests.
3. Implement the graph state machine so the graph mutation and last-applied Raft index are committed atomically in the same AevDB WAL record.
4. Integrate the authenticated peer frame codec with OpenRaft's `RaftNetworkFactory`, including TLS or an equivalent authenticated transport deployment, connection lifecycle, deadlines, retry/deduplication, and peer identity provisioning.
5. Implement snapshot build/install integrated with graph state and membership metadata.
6. Implement cluster bootstrap, leader changes, safe membership changes, and graceful shutdown.
7. Run three-process tests for leader loss, follower loss, partitions, restart, duplicate requests, and snapshot catch-up.
8. Pass OpenRaft storage test suites and publish repeatable fault-test results.

Do not enable distributed writes or claim linearizable reads until all items above are implemented and validated. The embedded AevDB engine remains independent of the cluster crate.
