# AevDB Validation Matrix

This document separates automated evidence from hardware and deployment claims. Passing CI is not a production durability or security certification.

## Automated checks

The standard Rust CI workflow runs formatting, all workspace targets, Clippy with warnings denied, and a repeatable embedded workload benchmark on Linux and Windows.

The Linux job also runs `multi_process_cluster`, which launches three independent operating-system processes. Each process owns its own OpenRaft node, TCP peer server, Raft WAL, and graph-state WAL.

The multi-process scenario checks:

1. Bootstrap and leader election across independent processes.
2. A quorum-confirmed write and follower replication.
3. Isolation of one minority voter and rejection of its write while the other two voters retain a quorum.
4. Continued majority writes and catch-up after the partition is healed.
5. Abrupt termination of the leader process, election of a replacement, and a subsequent committed write.
6. Snapshot creation after failover.
7. Restart of the terminated node from its existing WALs and recovery through the cluster's snapshot/log replication path.

The test removes the terminated process's `.lock` sidecars only after waiting for that process to exit. This models the documented operator procedure; the storage engine does not automatically reclaim stale locks.

The existing `three_node_cluster` integration scenario additionally exercises a five-node topology (three initial voters plus two learners), learner admission, joint-consensus promotion, in-process network isolation, leader shutdown, snapshot catch-up, and durable restart. It runs in the regular workspace test suite.

The pinned OpenRaft 0.10.2 `openraft::testing::log::Suite::test_all()` storage-v2 conformance suite now runs against the durable log store and graph state machine on both Linux and Windows. Additional storage tests cover WAL record replay, incomplete-tail recovery, checksum rejection, invalid sequence/index detection, commit monotonicity, vote safety, committed-entry truncation protection, and snapshot recovery/corruption handling. The suite validates the OpenRaft storage trait contract, but it does not prove physical power-loss durability or hardware behavior.

## Reproducing the automated checks

From the repository root:

```bash
cargo fmt --all -- --check
cargo test --workspace --all-targets
cargo test -p aevdb-cluster --test multi_process_cluster -- --nocapture
cargo clippy --workspace --all-targets -- -D warnings
cargo run --release -p aevdb --example workload_benchmark -- 10000
```

For the larger endurance workload:

```bash
cargo run --release -p aevdb --example endurance_benchmark -- 100000 300
```

Record the operating system, CPU, memory, filesystem, storage device, Rust toolchain, commit SHA, workload size, and duration with any benchmark result. Do not compare numbers from different environments as controlled measurements.

## Not yet demonstrated

The current CI environment does not establish:

- Survival of actual host power loss, controller-cache loss, or a device that falsely acknowledges flushes.
- Correctness on every supported filesystem, mount option, storage controller, or disk firmware.
- Disk-full, I/O error, partial-sector, controller reset, and media-corruption behavior under sustained concurrent replication.
- Cross-host latency, packet loss, reordering, NAT, asymmetric routing, and firewall behavior.
- Multi-hour or multi-day cluster stability and recovery under production-scale graph sizes.
- Formal OpenRaft storage-v2 conformance.
- Confidentiality or per-node cryptographic identity for the current shared-HMAC peer transport.

Until those checks are performed on the target deployment hardware and network, keep distributed mode experimental and off production workloads. Do not publish a claim of power-loss safety or production readiness based only on CI.
