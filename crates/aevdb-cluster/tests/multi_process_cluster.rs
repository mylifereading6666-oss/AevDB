#![cfg(unix)]

use serde_json::Value;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

struct Worker {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Worker {
    fn start(id: u64, addresses: &[String], root: &Path, bootstrap: bool) -> Self {
        let directory = root.join(format!("node-{id}"));
        let output = Command::new(env!("CARGO_BIN_EXE_cluster-validation-node"))
            .arg(id.to_string())
            .arg(addresses.join(","))
            .arg(directory)
            .arg(bootstrap.to_string())
            .arg("5a".repeat(32))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn independent Raft node process");
        let mut child = output;
        let input = child.stdin.take().expect("child stdin");
        let stdout = child.stdout.take().expect("child stdout");
        let mut worker = Self { child, input, output: BufReader::new(stdout) };
        let ready = worker.read_line();
        assert_eq!(ready["ready"], true, "node process failed to become ready");
        worker
    }

    fn read_line(&mut self) -> Value {
        let mut line = String::new();
        self.output.read_line(&mut line).expect("read child response");
        assert!(!line.is_empty(), "child process closed its control channel");
        serde_json::from_str(&line).expect("child emits valid JSON")
    }

    fn command(&mut self, command: &str) -> Value {
        writeln!(self.input, "{command}").expect("write child command");
        self.input.flush().expect("flush child command");
        self.read_line()
    }

    fn status(&mut self) -> Value {
        self.command("status")
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn shutdown(&mut self) {
        let _ = self.command("shutdown");
        let _ = self.child.wait();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn free_addresses() -> Vec<String> {
    let listeners = (0..3).map(|_| TcpListener::bind("127.0.0.1:0").unwrap()).collect::<Vec<_>>();
    listeners.iter().map(|listener| listener.local_addr().unwrap().to_string()).collect()
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("multi-process cluster condition did not become true before deadline");
}

#[test]
fn independent_processes_replicate_fail_over_and_recover_from_durable_state() {
    let root = tempfile::tempdir().expect("temporary root");
    let addresses = free_addresses();
    let mut node1 = Worker::start(1, &addresses, root.path(), true);
    let mut node2 = Worker::start(2, &addresses, root.path(), false);
    let mut node3 = Worker::start(3, &addresses, root.path(), false);

    wait_until(Duration::from_secs(30), || node1.status()["leader"] == 1);
    let write = node1.command("write 101");
    assert_eq!(write["ok"], true, "initial quorum write failed: {write}");
    wait_until(Duration::from_secs(20), || {
        node2.status()["node_count"] == 1 && node3.status()["node_count"] == 1
    });
    // Partition node 3 away from the two-node majority. Its write must not
    // become visible or be acknowledged without a quorum.
    assert_eq!(node1.command("revoke 3")["ok"], true);
    assert_eq!(node2.command("revoke 3")["ok"], true);
    assert_eq!(node3.command("revoke 1")["ok"], true);
    assert_eq!(node3.command("revoke 2")["ok"], true);
    let minority_write = node3.command("write 303");
    assert_eq!(minority_write["ok"], false, "minority partition unexpectedly committed a write: {minority_write}");
    assert_eq!(node3.status()["node_count"], 1, "minority partition applied an uncommitted write");

    let majority_write = node1.command("write 102");
    assert_eq!(majority_write["ok"], true, "majority quorum write failed: {majority_write}");
    wait_until(Duration::from_secs(20), || node2.status()["node_count"] == 2);

    assert_eq!(node1.command("allow 3")["ok"], true);
    assert_eq!(node2.command("allow 3")["ok"], true);
    assert_eq!(node3.command("allow 1")["ok"], true);
    assert_eq!(node3.command("allow 2")["ok"], true);
    wait_until(Duration::from_secs(20), || node3.status()["node_count"] == 2);
    assert_eq!(node1.command("snapshot")["ok"], true);

    // Kill the leader process without running its shutdown path.
    node1.kill();
    // The storage engine intentionally does not reclaim locks automatically.
    // The harness has waited for the owner process to exit, so it can safely
    // remove the two stale sidecars before reopening the durable WALs.
    for file in ["raft.wal.lock", "state.wal.lock"] {
        std::fs::remove_file(root.path().join("node-1").join(file))
            .expect("remove stale lock only after the child process has exited");
    }
    wait_until(Duration::from_secs(30), || {
        let leader2 = node2.status()["leader"].as_u64();
        let leader3 = node3.status()["leader"].as_u64();
        leader2.is_some_and(|id| id == 2 || id == 3)
            || leader3.is_some_and(|id| id == 2 || id == 3)
    });

    let leader = if node2.status()["leader"].as_u64() == Some(2) { 2 } else { 3 };
    let result = if leader == 2 { node2.command("write 202") } else { node3.command("write 202") };
    assert_eq!(result["ok"], true, "post-failover quorum write failed: {result}");
    wait_until(Duration::from_secs(20), || {
        node2.status()["node_count"] == 3 && node3.status()["node_count"] == 3
    });
    let snapshot = if leader == 2 { node2.command("snapshot") } else { node3.command("snapshot") };
    assert_eq!(snapshot["ok"], true, "post-failover snapshot failed: {snapshot}");

    // Re-open the killed node against the same durable log and state-machine files.
    node1 = Worker::start(1, &addresses, root.path(), false);
    assert_eq!(node1.command("recover")["ok"], true);
    wait_until(Duration::from_secs(30), || node1.status()["node_count"] == 3);
    assert_eq!(node1.status()["node_count"], 3);

    node1.shutdown();
    node2.shutdown();
    node3.shutdown();
}
