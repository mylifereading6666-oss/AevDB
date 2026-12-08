# ADR 0002: Initial append-only WAL

- **Status:** Accepted for prototype; subject to revision
- **Date:** 2026-12-08

## Context

The embedded engine needs a durable mutation log and deterministic recovery before adopting page-oriented storage, compaction, or a custom index format.

## Decision

Use a generic append-only write-ahead log with:
- An 8-byte file magic and 32-bit little-endian format version.
- Length-prefixed records with 64-bit sequential identifiers.
- CRC-32/ISO-HDLC checksums over sequence number and payload.
- A 64 MiB maximum record payload.
- Sync-before-successful-return for each append.
- Replay of contiguous records and truncation of an incomplete final record.
- An exclusive lock file to prevent concurrent database openers.

The current database facade encodes graph commands into WAL payloads. Atomic write batches are represented by an ordered list of graph mutations in one record; checkpoint snapshots are full graph snapshots.

## Consequences

- The implementation has no external runtime dependencies.
- Recovery and corruption handling are straightforward to test.
- CRC-32 is not cryptographic authentication.
- A stale lock file can remain after process termination and requires manual cleanup after verifying the process is gone.
- WAL growth is unbounded until checkpointing and compaction are implemented.
- Full-snapshot write batches have O(graph size) write amplification and are not suitable as the final transaction-log design.
- The format remains experimental until compatibility and crash-fault tests pass.
