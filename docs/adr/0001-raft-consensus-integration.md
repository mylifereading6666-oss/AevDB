# ADR 0001: Raft consensus integration boundary

- **Status:** Accepted for prototype integration; production replication is not implemented.
- **Date:** 2026-12-08

## Context

AevDB's first release is an embedded, single-process graph database. Distributed writes require a replicated state machine: nodes must agree on a committed log before graph mutations are applied. Implementing consensus directly inside AevDB would create a large correctness and maintenance burden.

The existing graph WAL stores graph commands and is not yet a Raft log store. Consensus metadata (votes, terms, membership, log IDs) must not be mixed casually with graph mutations.

## Decision

Use OpenRaft as the consensus engine, initially pinning the adapter dependency to exactly `openraft = 0.10.2`. Keep all OpenRaft-specific types and traits inside `aevdb-cluster`; do not expose them from `aevdb-core` or the embedded public API.

The version is pinned because OpenRaft documents that its API is unstable before 1.0.0. Upgrades require an explicit compatibility review and tests rather than a floating dependency update.

The application adapter must provide:
1. A durable Raft log store for entries, votes, membership, and log state.
2. A deterministic AevDB state machine that applies only committed entries.
3. A network implementation for AppendEntries, Vote, and snapshot transfer.
4. Snapshot creation/install and recovery tests.
5. Storage conformance tests and multi-node fault tests.

The first fault-tolerant topology uses an odd voter set of at least three nodes. Two-node clusters are not accepted as a fault-tolerant configuration. Node IDs are permanent and must never be reused for a different node.

## State-machine durability rule

Applying a committed Raft entry must be idempotent. The graph mutation batch and the corresponding applied-log index must become durable atomically. On restart, the state machine must replay committed entries after the last durable applied index exactly once. This requires a WAL command/snapshot format extension before the cluster can safely modify graph data.

Consensus metadata and graph state have separate responsibilities:
- Raft log storage persists terms, votes, membership, and replicated entries.
- AevDB graph storage persists applied graph state and its last-applied Raft index.
- Snapshots must bind graph contents, applied index, and membership metadata consistently.

## Read consistency

The initial cluster API will offer linearizable reads only through a quorum-confirmed path. Any future follower/stale read mode must be explicit in the request and documented as weaker consistency. A local embedded database remains independent and does not join a cluster unless explicitly configured.

## Security

Raft peer traffic and client HTTP traffic are separate trust boundaries. Peer RPC must authenticate the expected node identity and use encrypted transport when crossing an untrusted network. Cluster membership changes require an authorized administrative path. A client bearer token is not a substitute for peer identity.

## Consequences

- OpenRaft supplies the consensus algorithm; AevDB still owns durable log storage, graph state-machine integration, snapshots, transport, configuration, observability, and operations.
- The cluster crate currently defines only a versioned command envelope, type configuration, and initial topology validation. It does not start Raft nodes or replicate data.
- No distributed consistency or fault-tolerance guarantee may be claimed until the storage adapter, network transport, state machine, conformance suite, and partition/kill/restart tests pass.

## References

- OpenRaft 0.10.2 API documentation: https://docs.rs/openraft/0.10.2/openraft/
- OpenRaft getting-started guide: https://docs.rs/openraft/0.10.2/openraft/docs/getting_started/
