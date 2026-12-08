# ADR 0001: Embedded-first architecture

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

AevDB has a long-term distributed-database goal, but implementing networking, consensus, and cluster operations before a reliable local engine would multiply the number of failure modes and make correctness harder to establish.

## Decision

Build the first usable engine as an embedded Rust library. Applications open a local database file and call Rust APIs in-process. The core, graph, and storage crates must not require a server process or network access.

A separate server/API adapter may be added after single-node storage, graph operations, transactions, and recovery meet their acceptance criteria. Replication and sharding remain later milestones.

## Consequences

- The first release is simpler to run and test.
- Storage and graph correctness can be validated without network variables.
- The public database API must be stable enough to serve both embedded callers and a future server adapter.
- Distributed behavior is not implied by the initial project goal and must not be advertised as implemented.
