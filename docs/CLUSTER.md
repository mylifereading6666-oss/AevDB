# AevDB Cluster — Distributed Prototype

This document describes the current distributed prototype. A successful build or integration test is not, by itself, evidence of production readiness. Do not expose distributed writes to production traffic until the outstanding fault, security, and storage validation is complete.

## Implemented components

The `aevdb-cluster` crate currently includes:

- A versioned replicated-command envelope with request IDs and payload-size validation.
- Cluster configuration validation: an odd initial voter set of at least three nodes, unique non-zero node IDs, a local node present in the membership, and election/heartbeat timing checks.
- An OpenRaft 0.10.2 `RaftLogStorage` adapter backed by AevDB's checksummed append-only WAL. It persists log entries, votes, commit position, truncation, and purge markers; it validates index continuity and commit monotonicity, ignores repeated or stale purge requests, and permits purging committed indexes already covered by a snapshot.
- A durable graph state machine implementing OpenRaft's storage-v2 state-machine API. A graph mutation and its applied log position are recorded in the same WAL record. It also persists membership metadata, deduplicates request IDs, builds snapshots, and validates snapshot metadata during installation.
- An authenticated TCP peer transport implementing OpenRaft's `RaftNetworkFactory` and `RaftNetworkV2` interfaces for vote, pre-vote, append, snapshot, and transfer-leader RPCs.
- Length-delimited peer frames with protocol version, sender/receiver IDs, request IDs, HMAC-SHA256 integrity checks, and a bounded frame size.
- Chunked snapshot transfer with ordered offsets, per-transfer SHA-256 verification, a 64 MiB maximum snapshot size, at most two staged transfers per node, and expiry of abandoned transfers.
- A bounded peer server (256 concurrent connections) with a mutable peer allow-list and observable counters for accepted connections, authenticated/rejected frames, Raft RPCs, snapshot transfers, and handler errors.
- A high-level node API for bootstrap, quorum-confirmed graph writes, ReadIndex linearizable reads, local follower diagnostics, learner admission, voter changes using OpenRaft joint consensus, recovery waiting, and graceful shutdown.
- A five-node in-process integration scenario covering a three-voter cluster, two learner admissions and joint-consensus promotions, duplicate request IDs, a network partition and quorum write, leader loss, snapshot catch-up, and durable restart. A separate Linux test launches three independent OS processes and checks quorum replication, minority-write rejection, leader-process termination, re-election, post-failover snapshot transfer, and restart recovery. See [Validation Matrix](VALIDATION.md) for exact coverage and limits.
- The earlier immutable snapshot-file store and durable-journal primitives remain available as standalone persistence utilities.

## Operational requirements and security limits

- Each node needs a stable node ID and separate persistent paths for its Raft log and graph state-machine WAL.
- Bootstrap the initial membership on exactly one pristine node. Other initial members start with empty stores and receive the membership through replication.
- Call `wait_for_recovery` before serving follower reads after restart. Use the ReadIndex-backed read method for linearizable reads; the local graph accessor is diagnostic only and may be stale.
- To start a joining node, use `AevDbClusterNode::open_for_node` with the existing cluster's validated timing/size configuration and the new non-zero node ID; the new ID does not have to be in the initial voter list. Provision its network endpoint and update the authenticated peer allow-list on all participating nodes. Then call `add_learner`, wait for catch-up, and promote it with `change_voters` (which uses joint consensus and currently requires an odd voter count of at least three).
- The TCP transport currently uses a shared HMAC key. HMAC provides integrity/authentication for nodes holding that shared key, but it does not encrypt traffic and does not provide per-node cryptographic identity when all peers share the same key. There is no TLS or automated key rotation. Use only a trusted, access-controlled private network; do not treat this transport as production-hardened.
- Snapshot staging is memory-backed and bounded. Large snapshots above 64 MiB are rejected; abandoned transfers expire after 60 seconds.
- The peer allow-list and membership are separate controls. Membership changes must be coordinated with peer-registry updates so legitimate new members can communicate and removed members lose access.
- The five-node integration test runs multiple independent Raft nodes and TCP servers in one test process. The separate three-process test provides process isolation on Linux, but neither test substitutes for cross-host, physical power-loss, disk-device corruption, or long-duration fault testing.

## Validation still required

Before enabling production distributed writes, complete and publish automated results for:

1. OpenRaft storage-conformance tests against the durable log and graph state machine.
2. Multi-process coverage of follower loss, cross-host partitions, restart/rejoin, duplicate requests under retries, membership changes, and rolling snapshot catch-up.
3. Crash consistency and physical power-loss testing across supported filesystems and operating systems.
4. Long-running replication and recovery tests under larger graph and snapshot sizes.
5. A security review of peer authentication, key provisioning/rotation, transport confidentiality, resource limits, and membership/allow-list synchronization.
6. Cross-host testing with packet loss, delay, reordering, and asymmetric reachability.

The embedded AevDB engine remains usable independently. Distributed mode should remain opt-in and considered experimental until these checks are complete.
