use aevdb_cluster::{
    AevDbClusterNode, ClusterConfig, ClusterMember, GraphMutation, PeerServerStats, ReplicatedResponse,
};
use aevdb_core::{NodeId, NodeRecord, Properties};
use std::collections::BTreeSet;
use std::net::TcpListener;
use std::time::Duration;

fn free_addresses(count: usize) -> Vec<String> {
    let listeners = (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
        .collect::<Vec<_>>();
    listeners
        .iter()
        .map(|listener| listener.local_addr().expect("local address").to_string())
        .collect()
}

async fn wait_for_tcp_server(address: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if tokio::net::TcpStream::connect(address).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("TCP peer server did not start listening");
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
        heartbeat_interval_ms: 250,
        election_timeout_min_ms: 1_000,
        election_timeout_max_ms: 2_000,
        max_command_bytes: 1024 * 1024,
    }
}

async fn wait_for_leader(
    node: &AevDbClusterNode,
    allowed: &[u64],
    timeout_after: Duration,
) -> u64 {
    wait_for_any_leader(&[node], allowed, timeout_after, &[]).await
}

async fn wait_for_any_leader(
    nodes: &[&AevDbClusterNode],
    allowed: &[u64],
    timeout_after: Duration,
    stats: &[(&str, PeerServerStats)],
) -> u64 {
    tokio::time::timeout(timeout_after, async {
        loop {
            for node in nodes {
                let leader = node.current_leader().or_else(|| {
                    (node.server_state() == openraft::ServerState::Leader).then_some(node.node_id())
                });
                if let Some(id) = leader {
                    if allowed.contains(&id) {
                        return id;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let states = nodes.iter()
            .map(|node| format!(
                "node={} state={:?} leader={:?} metrics={}",
                node.node_id(), node.server_state(), node.current_leader(), node.metrics_debug()
            ))
            .collect::<Vec<_>>()
            .join("; ");
        let peer_stats = stats.iter()
            .map(|(name, stats)| format!("{name}={:?}", stats.snapshot()))
            .collect::<Vec<_>>()
            .join("; ");
        panic!("leader election timed out: {states}; peer transport: {peer_stats}");
    })
}

async fn write_eventually(
    node: &AevDbClusterNode,
    request_id: [u8; 16],
    mutation: &GraphMutation,
) -> ReplicatedResponse {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(response) = node.write_graph(request_id, mutation).await {
                return response;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Raft leader did not accept the write before the deadline")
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
    let all_addresses = free_addresses(5);
    let addresses = all_addresses[..3].to_vec();
    let joining_addresses = [all_addresses[3].clone(), all_addresses[4].clone()];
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
    let registry1 = server1.peer_registry();
    let registry2 = server2.peer_registry();
    let registry3 = server3.peer_registry();
    let stats1 = server1.stats();
    let stats2 = server2.stats();
    let stats3 = server3.stats();
    let server1_task = tokio::spawn(server1.run(addresses[0].parse().expect("address 1")));
    let server2_task = tokio::spawn(server2.run(addresses[1].parse().expect("address 2")));
    let server3_task = tokio::spawn(server3.run(addresses[2].parse().expect("address 3")));
    for address in &addresses {
        wait_for_tcp_server(address).await;
    }

    tokio::time::timeout(
        Duration::from_secs(15),
        node1.bootstrap(&config(1, &addresses)),
    )
    .await
    .expect("cluster bootstrap timed out")
    .expect("bootstrap cluster");
    assert_eq!(
        wait_for_leader(&node1, &[1], Duration::from_secs(30)).await,
        1
    );

    let first = NodeRecord::new(
        NodeId(1),
        vec!["IntegrationTest".to_owned()],
        Properties::new(),
    )
    .expect("first node record");
    let first_mutation = GraphMutation::InsertNode { node: first };
    let first_response = write_eventually(&node1, [1; 16], &first_mutation).await;
    wait_for_node_count(&node2, 1).await;
    wait_for_node_count(&node3, 1).await;

    let duplicate_response = write_eventually(&node1, [1; 16], &first_mutation).await;
    assert_eq!(duplicate_response.applied_log_index, first_response.applied_log_index);
    assert_eq!(node1.read_graph_local().expect("deduplicated graph").node_count(), 1);

    // Isolate node 3. Nodes 1 and 2 still have a quorum and can commit; node 3
    // must not elect itself or apply the partitioned write until connectivity returns.
    registry1.revoke(3).expect("partition node 3 from node 1");
    registry2.revoke(3).expect("partition node 3 from node 2");
    registry3.revoke(1).expect("partition node 1 from node 3");
    registry3.revoke(2).expect("partition node 2 from node 3");
    let partitioned = NodeRecord::new(
        NodeId(6),
        vec!["QuorumWrite".to_owned()],
        Properties::new(),
    )
    .expect("partition test node record");
    let partitioned_mutation = GraphMutation::InsertNode { node: partitioned };
    write_eventually(&node1, [6; 16], &partitioned_mutation).await;
    wait_for_node_count(&node2, 2).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_ne!(node3.current_leader(), Some(3), "isolated minority must not become leader");
    assert_eq!(node3.read_graph_local().expect("isolated follower graph").node_count(), 1);

    registry1.allow(3).expect("restore node 3 on node 1");
    registry2.allow(3).expect("restore node 3 on node 2");
    registry3.allow(1).expect("restore node 1 on node 3");
    registry3.allow(2).expect("restore node 2 on node 3");
    wait_for_node_count(&node3, 2).await;
    wait_for_any_leader(&[&node3], &[1], Duration::from_secs(20), &[("node1", stats1.clone()), ("node2", stats2.clone()), ("node3", stats3.clone())]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;

    tokio::time::timeout(Duration::from_secs(15), node1.shutdown())
        .await
        .expect("graceful leader shutdown timed out")
        .expect("graceful leader shutdown");
    server1_task.abort();

    let elected = wait_for_any_leader(&[&node2, &node3], &[2, 3], Duration::from_secs(30), &[("node2", stats2.clone()), ("node3", stats3.clone())]).await;
    let new_leader = if elected == 2 { &node2 } else { &node3 };

    // Join two new nodes as learners, then promote them through joint consensus.
    registry1.allow(4).expect("allow learner 4 on node 1");
    registry1.allow(5).expect("allow learner 5 on node 1");
    registry2.allow(4).expect("allow learner 4 on node 2");
    registry2.allow(5).expect("allow learner 5 on node 2");
    registry3.allow(4).expect("allow learner 4 on node 3");
    registry3.allow(5).expect("allow learner 5 on node 3");

    let node4 = AevDbClusterNode::open_for_node(
        &config(1, &addresses),
        4,
        directory.path().join("node4-raft.log"),
        directory.path().join("node4-state.log"),
        peer_key.clone(),
    )
    .await
    .expect("open joining node 4");
    let node5 = AevDbClusterNode::open_for_node(
        &config(1, &addresses),
        5,
        directory.path().join("node5-raft.log"),
        directory.path().join("node5-state.log"),
        peer_key.clone(),
    )
    .await
    .expect("open joining node 5");

    let server4 = node4
        .peer_server(BTreeSet::from([1, 2, 3, 5]), peer_key.clone())
        .expect("node 4 server");
    let server5 = node5
        .peer_server(BTreeSet::from([1, 2, 3, 4]), peer_key.clone())
        .expect("node 5 server");
    let stats4 = server4.stats();
    let stats5 = server5.stats();
    let server4_task = tokio::spawn(server4.run(joining_addresses[0].parse().expect("address 4")));
    let server5_task = tokio::spawn(server5.run(joining_addresses[1].parse().expect("address 5")));
    wait_for_tcp_server(&joining_addresses[0]).await;
    wait_for_tcp_server(&joining_addresses[1]).await;

    tokio::time::timeout(
        Duration::from_secs(30),
        new_leader.add_learner(4, joining_addresses[0].clone()),
    )
    .await
    .expect("learner 4 admission timed out")
    .expect("add learner 4");
    tokio::time::timeout(
        Duration::from_secs(30),
        new_leader.add_learner(5, joining_addresses[1].clone()),
    )
    .await
    .expect("learner 5 admission timed out")
    .expect("add learner 5");
    tokio::time::timeout(
        Duration::from_secs(30),
        new_leader.change_voters(BTreeSet::from([1, 2, 3, 4, 5]), false),
    )
    .await
    .expect("joint-consensus membership change timed out")
    .expect("promote learners using joint consensus");
    wait_for_node_count(&node4, 2).await;
    wait_for_node_count(&node5, 2).await;
    let elected_after_membership =
        wait_for_any_leader(&[&node2, &node3, &node4, &node5], &[2, 3, 4, 5], Duration::from_secs(30), &[("node2", stats2.clone()), ("node3", stats3.clone()), ("node4", stats4.clone()), ("node5", stats5.clone())]).await;
    let new_leader = match elected_after_membership {
        2 => &node2,
        3 => &node3,
        4 => &node4,
        5 => &node5,
        _ => unreachable!("leader was constrained to online nodes"),
    };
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

    wait_for_node_count(&node2, 6).await;
    wait_for_node_count(&node3, 6).await;
    wait_for_node_count(&node4, 6).await;
    wait_for_node_count(&node5, 6).await;
    tokio::time::timeout(Duration::from_secs(30), new_leader.trigger_snapshot())
        .await
        .expect("snapshot build timed out")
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
        .peer_server(BTreeSet::from([2, 3, 4, 5]), peer_key.clone())
        .expect("restarted node 1 server");
    let restarted_server_task = tokio::spawn(
        restarted_server.run(addresses[0].parse().expect("address 1")),
    );
    node1
        .wait_for_recovery(Duration::from_secs(20))
        .await
        .expect("recover committed state after restart");
    assert_eq!(node1.read_graph_local().expect("recovered graph").node_count(), 6);

    tokio::time::timeout(Duration::from_secs(15), node1.shutdown())
        .await
        .expect("shutdown restarted node 1 timed out")
        .expect("shutdown restarted node 1");
    tokio::time::timeout(Duration::from_secs(15), node2.shutdown())
        .await
        .expect("shutdown node 2 timed out")
        .expect("shutdown node 2");
    tokio::time::timeout(Duration::from_secs(15), node3.shutdown())
        .await
        .expect("shutdown node 3 timed out")
        .expect("shutdown node 3");
    tokio::time::timeout(Duration::from_secs(15), node4.shutdown())
        .await
        .expect("shutdown node 4 timed out")
        .expect("shutdown node 4");
    tokio::time::timeout(Duration::from_secs(15), node5.shutdown())
        .await
        .expect("shutdown node 5 timed out")
        .expect("shutdown node 5");
    restarted_server_task.abort();
    server2_task.abort();
    server3_task.abort();
    server4_task.abort();
    server5_task.abort();
}
