//! High-level OpenRaft node lifecycle and cluster membership operations.
use crate::{
    make_graph_command, AevDbRaftConfig, ClusterConfig, ClusterConfigError,
    GraphMutation, GraphStateMachine, ReplicatedResponse, TcpNetworkFactory, TcpRaftServer,
};
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config as RaftConfig, Raft, ReadPolicy, SnapshotPolicy};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::time::Duration;

/// Concrete AevDB Raft node using the durable graph state machine and TCP peer transport.
pub struct AevDbClusterNode {
    node_id: u64,
    raft: Raft<AevDbRaftConfig, GraphStateMachine<AevDbRaftConfig>>,
    state_machine: GraphStateMachine<AevDbRaftConfig>,
    max_command_bytes: usize,
}

impl AevDbClusterNode {
    pub async fn open(
        cluster: &ClusterConfig,
        log_path: impl AsRef<Path>,
        state_path: impl AsRef<Path>,
        shared_peer_key: Vec<u8>,
    ) -> io::Result<Self> {
        Self::open_for_node(
            cluster,
            cluster.local_node_id,
            log_path,
            state_path,
            shared_peer_key,
        )
        .await
    }

    /// Open a node using an existing cluster's timing and command limits.
    /// The node ID may be absent from the current voter list when joining as a learner.
    pub async fn open_for_node(
        cluster: &ClusterConfig,
        node_id: u64,
        log_path: impl AsRef<Path>,
        state_path: impl AsRef<Path>,
        shared_peer_key: Vec<u8>,
    ) -> io::Result<Self> {
        cluster.validate().map_err(|e: ClusterConfigError| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        if node_id == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "node ID must be non-zero"));
        }
        let raft_config = RaftConfig {
            heartbeat_interval: cluster.heartbeat_interval_ms,
            election_timeout_min: cluster.election_timeout_min_ms,
            election_timeout_max: cluster.election_timeout_max_ms,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(1),
            replication_lag_threshold: 2,
            max_in_snapshot_log_to_keep: 0,
            purge_batch_size: 1,
            ..RaftConfig::default()
        }.validate().map_err(io::Error::other)?;
        let log_store = crate::OpenRaftLogStore::<AevDbRaftConfig>::open(log_path)?;
        let state_machine = GraphStateMachine::<AevDbRaftConfig>::open(state_path)?;
        let network = TcpNetworkFactory::new(node_id, shared_peer_key)?;
        let raft = Raft::new(
            node_id,
            std::sync::Arc::new(raft_config),
            network,
            log_store,
            state_machine.clone(),
        ).await.map_err(io::Error::other)?;

        Ok(Self {
            node_id,
            raft,
            state_machine,
            max_command_bytes: cluster.max_command_bytes,
        })
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn current_leader(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub fn server_state(&self) -> openraft::ServerState {
        self.raft.metrics().borrow_watched().state
    }

    pub fn metrics_debug(&self) -> String {
        format!("{:?}", self.raft.metrics().borrow_watched())
    }

    pub fn raft(&self) -> &Raft<AevDbRaftConfig, GraphStateMachine<AevDbRaftConfig>> {
        &self.raft
    }

    /// Initialize a new cluster on exactly one pristine node.
    /// Other nodes must start with empty stores and wait for replicated membership.
    pub async fn bootstrap(&self, cluster: &ClusterConfig) -> io::Result<()> {
        cluster.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        if cluster.local_node_id != self.node_id {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "cluster config local node ID mismatch"));
        }
        let members = cluster.members.iter()
            .map(|member| (member.id, BasicNode::new(&member.raft_address)))
            .collect::<BTreeMap<_, _>>();
        self.raft.initialize(members).await.map_err(io::Error::other)
    }

    /// Wait for the durable state machine to catch up before serving follower reads.
    pub async fn wait_for_recovery(&self, timeout: Duration) -> io::Result<()> {
        self.raft.wait_for_recovery(Some(timeout)).await
            .map(|_| ())
            .map_err(io::Error::other)
    }

    /// Apply a graph mutation through Raft. Success means the command was committed and applied.
    pub async fn write_graph(&self, request_id: [u8; 16], mutation: &GraphMutation) -> io::Result<ReplicatedResponse> {
        let command = make_graph_command(request_id, mutation)?;
        if command.payload.len() > self.max_command_bytes {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "command exceeds cluster max_command_bytes"));
        }
        let result = self.raft.client_write(command).await.map_err(io::Error::other)?;
        Ok(result.data)
    }

    /// Return the locally applied graph state without a quorum read barrier.
    /// This is intended for replication diagnostics and follower-local inspection only.
    pub fn read_graph_local(&self) -> io::Result<aevdb_graph::Graph> {
        self.state_machine.graph_snapshot()
    }

    /// Establish a quorum-confirmed read barrier before returning the local graph view.
    pub async fn read_graph_linearizable(&self) -> io::Result<aevdb_graph::Graph> {
        self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await.map_err(io::Error::other)?;
        self.state_machine.graph_snapshot()
    }

    /// Force an immediate state-machine snapshot and log compaction.
    pub async fn trigger_snapshot(&self) -> io::Result<()> {
        self.raft.trigger().snapshot().await.map_err(io::Error::other)
    }

    /// Add a learner and wait for it to catch up before promoting it to voter.
    pub async fn add_learner(&self, node_id: u64, raft_address: impl Into<String>) -> io::Result<()> {
        if node_id == 0 || node_id == self.node_id {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid learner node ID"));
        }
        self.raft.add_learner(node_id, BasicNode::new(raft_address.into()), true)
            .await.map(|_| ()).map_err(io::Error::other)
    }

    /// Change the voter set using OpenRaft's joint-consensus membership procedure.
    pub async fn change_voters(&self, voter_ids: BTreeSet<u64>, retain_removed_as_learners: bool) -> io::Result<()> {
        if voter_ids.len() < 3 || voter_ids.len() % 2 == 0 || voter_ids.contains(&0) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "voter set must contain an odd number of at least three non-zero IDs"));
        }
        self.raft.change_membership(voter_ids, retain_removed_as_learners)
            .await.map(|_| ()).map_err(io::Error::other)
    }

    /// Construct the authenticated peer RPC server. Keep the returned registry and add
    /// newly admitted peer IDs before starting their RPC traffic.
    pub fn peer_server(
        &self,
        allowed_peer_ids: BTreeSet<u64>,
        shared_peer_key: Vec<u8>,
    ) -> io::Result<TcpRaftServer<AevDbRaftConfig, GraphStateMachine<AevDbRaftConfig>>> {
        TcpRaftServer::new(self.raft.clone(), self.node_id, allowed_peer_ids, shared_peer_key)
    }

    pub async fn shutdown(&self) -> io::Result<()> {
        self.raft.shutdown().await.map_err(io::Error::other)
    }
}
