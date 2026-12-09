use aevdb_cluster::{
    AevDbClusterNode, ClusterConfig, ClusterMember, GraphMutation,
};
use aevdb_core::{NodeId, NodeRecord, Properties};
use std::collections::BTreeSet;
use std::net::TcpListener;
use std::time::Duration;

fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local address").to_string()
}

fn config(local_node_id: u64, addresses: &[String]) -> ClusterConfig {
    ClusterConfig {
        local_node_id,
        members: addresses
            .iter()
            .enumerate()
            .map(|(index, address)| ClusterMember {
                id: index as u64 + 1,
                raft_address: address.clone(),
            })
            .collect(),
        heartbeat_interval_ms: 150,
        election_timeout_min_ms: 700,
        election_timeout_max_ms: 1_400,
        max_command_bytes: 1024 * 1024,
    }
}

async fn wait_for_leader(
    node: &AevDbClusterNode,
    allowed: &[u64],
    timeout_after: Duration,
) -> u64 {
    tokio::time::timeout(timeout_after, async {
        loop {
            let leader = node.current_leader();
            if let Some(id) = leader {
                if allowed.contains(&id) {
                    return id;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("leader election timed out")
}

async fn write_eventually(
    node: &AevDbClusterNode,
    request_id: [u8; 16],
    mutation: &GraphMutation,
) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if node.write_graph(request_id, mutation).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Raft leader did not accept the write before the deadline");
}

async fn wait_for_node_count(node: &AevDbClusterNode, count: usize) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if node
                .read_graph_local()
                .map(|graph| graph.node_count() >= count)
                .unwrap_or(false)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("replicated graph did not catch up");
}

#[tokio::test]
async fn three_node_cluster_replicates_and_recovers_after_leader_loss() {
    let directory = tempfile::tempdir().expect("temporary data directory");
    let addresses = vec![free_address(), free_address(), free_address()];
    let peer_key = vec![0x5a; 32];

    let node1 = AevDbClusterNode::open(
        &config(1, &addresses),
        directory.path().join("node1-raft.log"),
        directory.path().join("node1-state.log"),
        peer_key.clone(),
    )
    .await
    .expect("open node 1");
    let node2 = AevDbClusterNode::open(
        &config(2, &addresses),
        directory.path().join("node2-raft.log"),
        directory.path().join("node2-state.log"),
        peer_key.clone(),
    )
    .await
    .expect("open node 2");
    let node3 = AevDbClusterNode::open(
        &config(3, &addresses),
        directory.path().join("node3-raft.log"),
        directory.path().join("node3-state.log"),
        peer_key.clone(),
    )
    .await
    .expect("open node 3");

    let peers = [
        BTreeSet::from([2, 3]),
        BTreeSet::from([1, 3]),
        BTreeSet::from([1, 2]),
    ];
    let server1 = node1.peer_server(peers[0].clone(), peer_key.clone()).expect("node 1 server");
    let server2 = node2.peer_server(peers[1].clone(), peer_key.clone()).expect("node 2 server");
    let server3 = node3.peer_server(peers[2].clone(), peer_key.clone()).expect("node 3 server");
    let server1_task = tokio::spawn(server1.run(addresses[0].parse().expect("address 1")));
    let server2_task = tokio::spawn(server2.run(addresses[1].parse().expect("address 2")));
    let server3_task = tokio::spawn(server3.run(addresses[2].parse().expect("address 3")));
    tokio::time::sleep(Duration::from_millis(150)).await;

    node1.bootstrap(&config(1, &addresses)).await.expect("bootstrap cluster");
    assert_eq!(
        wait_for_leader(&node1, &[1], Duration::from_secs(15)).await,
        1
    );

    let first = NodeRecord::new(
        NodeId(1),
        vec!["IntegrationTest".to_owned()],
        Properties::new(),
    )
    .expect("first node record");
    node1
        .write_graph([1; 16], &GraphMutation::InsertNode { node: first })
        .await
        .expect("replicated write");
    wait_for_node_count(&node2, 1).await;
    wait_for_node_count(&node3, 1).await;

    node1.shutdown().await.expect("graceful leader shutdown");
    server1_task.abort();

    let elected = wait_for_leader(&node2, &[2, 3], Duration::from_secs(20)).await;
    let new_leader = if elected == 2 { &node2 } else { &node3 };
    let second = NodeRecord::new(
        NodeId(2),
        vec!["AfterFailover".to_owned()],
        Properties::new(),
    )
    .expect("second node record");
    let second_mutation = GraphMutation::InsertNode { node: second };
    write_eventually(new_leader, [2; 16], &second_mutation).await;

    for id in 3..=5 {
        let record = NodeRecord::new(
            NodeId(id),
            vec!["SnapshotCatchup".to_owned()],
            Properties::new(),
        )
        .expect("snapshot catch-up node record");
        let mutation = GraphMutation::InsertNode { node: record };
        write_eventually(new_leader, [id as u8; 16], &mutation).await;
    }

    wait_for_node_count(&node2, 5).await;
    wait_for_node_count(&node3, 5).await;
    new_leader
        .trigger_snapshot()
        .await
        .expect("build snapshot and compact the replicated log");

    // Restart the former leader with the same durable paths and wait until its
    // state machine has recovered the cluster's committed state.
    drop(node1);
    let node1 = AevDbClusterNode::open(
        &config(1, &addresses),
        directory.path().join("node1-raft.log"),
        directory.path().join("node1-state.log"),
        peer_key.clone(),
    )
    .await
    .expect("restart node 1 from durable storage");
    let restarted_server = node1
        .peer_server(peers[0].clone(), peer_key.clone())
        .expect("restarted node 1 server");
    let restarted_server_task = tokio::spawn(
        restarted_server.run(addresses[0].parse().expect("address 1")),
    );
    node1
        .wait_for_recovery(Duration::from_secs(20))
        .await
        .expect("recover committed state after restart");
    assert_eq!(node1.read_graph_local().expect("recovered graph").node_count(), 5);

    node1.shutdown().await.expect("shutdown restarted node 1");
    node2.shutdown().await.expect("shutdown node 2");
    node3.shutdown().await.expect("shutdown node 3");
    restarted_server_task.abort();
    server2_task.abort();
    server3_task.abort();
}
