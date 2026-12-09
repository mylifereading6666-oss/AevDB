//! Distributed-consensus integration boundary for AevDB.
//!
//! This crate defines the versioned command contract and validated cluster
//! configuration. It does not yet start Raft nodes or replicate database
//! mutations. Durable log storage, state-machine application, network RPC,
//! snapshots, and OpenRaft storage-conformance tests are required before
//! distributed mode can be enabled.

use serde::{Deserialize, Serialize};
use std::fmt;
pub mod durable_log;
pub mod snapshot;
pub mod rpc;
pub mod raft_log_store;
pub mod graph_state_machine;
pub mod network;
pub mod node;
pub use node::AevDbClusterNode;
pub use network::{PeerRegistry, TcpNetworkFactory, TcpPeerNetwork, TcpRaftServer};
pub use graph_state_machine::{GraphMutation, GraphStateMachine, make_graph_command};
pub use raft_log_store::OpenRaftLogStore;
pub use rpc::{PeerFrame, PeerRequest, PeerResponse, read_frame as read_peer_frame, write_frame as write_peer_frame};
pub use snapshot::{ClusterSnapshot, SnapshotStore};
pub use durable_log::{DurableConsensusLog, DurableLogError, StoredRaftEntry, StoredVote};

/// Versioned command envelope replicated by the consensus state machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedCommand {
    pub schema_version: u16,
    pub request_id: [u8; 16],
    pub payload: Vec<u8>,
}

impl ReplicatedCommand {
    pub const CURRENT_SCHEMA_VERSION: u16 = 1;
    pub const MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

    pub fn validate(&self) -> Result<(), ClusterConfigError> {
        if self.schema_version != Self::CURRENT_SCHEMA_VERSION {
            return Err(ClusterConfigError::UnsupportedCommandVersion(
                self.schema_version,
            ));
        }
        if self.request_id.iter().all(|byte| *byte == 0) {
            return Err(ClusterConfigError::EmptyRequestId);
        }
        if self.payload.is_empty() || self.payload.len() > Self::MAX_PAYLOAD_BYTES {
            return Err(ClusterConfigError::InvalidPayloadSize(self.payload.len()));
        }
        Ok(())
    }
}

impl fmt::Display for ReplicatedCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "AevDBCommand(version={}, bytes={})",
            self.schema_version,
            self.payload.len()
        )
    }
}

/// Response returned after a replicated command has been applied.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicatedResponse {
    pub applied_log_index: u64,
    pub result_payload: Vec<u8>,
}

impl fmt::Display for ReplicatedResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "AevDBResponse(applied_log_index={}, bytes={})",
            self.applied_log_index,
            self.result_payload.len()
        )
    }
}

// Concrete OpenRaft type configuration used by the future cluster adapter.
openraft::declare_raft_types!(
    pub AevDbRaftConfig: D = ReplicatedCommand, R = ReplicatedResponse
);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMember {
    pub id: u64,
    pub raft_address: String,
}

/// Initial guardrails for a fault-tolerant cluster configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub local_node_id: u64,
    pub members: Vec<ClusterMember>,
    pub heartbeat_interval_ms: u64,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub max_command_bytes: usize,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            local_node_id: 1,
            members: Vec::new(),
            heartbeat_interval_ms: 250,
            election_timeout_min_ms: 1_000,
            election_timeout_max_ms: 2_000,
            max_command_bytes: 4 * 1024 * 1024,
        }
    }
}

impl ClusterConfig {
    pub fn validate(&self) -> Result<(), ClusterConfigError> {
        if self.local_node_id == 0 {
            return Err(ClusterConfigError::InvalidLocalNodeId);
        }
        if self.members.len() < 3 || self.members.len() % 2 == 0 {
            return Err(ClusterConfigError::VoterCountMustBeOddAndAtLeastThree);
        }
        let mut ids = std::collections::BTreeSet::new();
        for member in &self.members {
            if member.id == 0 || !ids.insert(member.id) {
                return Err(ClusterConfigError::DuplicateOrInvalidMemberId(member.id));
            }
            if member.raft_address.trim().is_empty() {
                return Err(ClusterConfigError::EmptyMemberAddress(member.id));
            }
        }
        if !ids.contains(&self.local_node_id) {
            return Err(ClusterConfigError::LocalNodeMissingFromMembership);
        }
        if self.heartbeat_interval_ms == 0
            || self.election_timeout_min_ms <= self.heartbeat_interval_ms
            || self.election_timeout_max_ms <= self.election_timeout_min_ms
        {
            return Err(ClusterConfigError::InvalidElectionTiming);
        }
        if self.max_command_bytes == 0
            || self.max_command_bytes > ReplicatedCommand::MAX_PAYLOAD_BYTES
        {
            return Err(ClusterConfigError::InvalidCommandLimit);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterConfigError {
    InvalidLocalNodeId,
    VoterCountMustBeOddAndAtLeastThree,
    DuplicateOrInvalidMemberId(u64),
    EmptyMemberAddress(u64),
    LocalNodeMissingFromMembership,
    InvalidElectionTiming,
    InvalidCommandLimit,
    UnsupportedCommandVersion(u16),
    EmptyRequestId,
    InvalidPayloadSize(usize),
}

impl fmt::Display for ClusterConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLocalNodeId => write!(formatter, "local node ID must be non-zero"),
            Self::VoterCountMustBeOddAndAtLeastThree => {
                write!(formatter, "cluster requires an odd voter count of at least three")
            }
            Self::DuplicateOrInvalidMemberId(id) => {
                write!(formatter, "member ID {id} is zero or duplicated")
            }
            Self::EmptyMemberAddress(id) => {
                write!(formatter, "member {id} has an empty Raft address")
            }
            Self::LocalNodeMissingFromMembership => {
                write!(formatter, "local node is not present in cluster membership")
            }
            Self::InvalidElectionTiming => {
                write!(formatter, "election timeouts must exceed a non-zero heartbeat interval")
            }
            Self::InvalidCommandLimit => {
                write!(formatter, "maximum command size is outside the supported range")
            }
            Self::UnsupportedCommandVersion(version) => {
                write!(formatter, "unsupported replicated command version: {version}")
            }
            Self::EmptyRequestId => write!(formatter, "request ID must not be all zeroes"),
            Self::InvalidPayloadSize(size) => {
                write!(formatter, "replicated payload size is invalid: {size} bytes")
            }
        }
    }
}

impl std::error::Error for ClusterConfigError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn three_node_config() -> ClusterConfig {
        ClusterConfig {
            local_node_id: 1,
            members: vec![
                ClusterMember { id: 1, raft_address: "127.0.0.1:9101".to_owned() },
                ClusterMember { id: 2, raft_address: "127.0.0.1:9102".to_owned() },
                ClusterMember { id: 3, raft_address: "127.0.0.1:9103".to_owned() },
            ],
            ..ClusterConfig::default()
        }
    }

    #[test]
    fn accepts_a_valid_three_voter_configuration() {
        assert!(three_node_config().validate().is_ok());
    }

    #[test]
    fn rejects_even_voter_count_and_duplicate_ids() {
        let mut config = three_node_config();
        config.members.pop();
        assert_eq!(
            config.validate(),
            Err(ClusterConfigError::VoterCountMustBeOddAndAtLeastThree)
        );

        let mut config = three_node_config();
        config.members[2].id = 2;
        assert_eq!(
            config.validate(),
            Err(ClusterConfigError::DuplicateOrInvalidMemberId(2))
        );
    }

    #[test]
    fn rejects_invalid_replicated_command_envelopes() {
        let mut command = ReplicatedCommand {
            schema_version: 1,
            request_id: [1; 16],
            payload: vec![1, 2, 3],
        };
        assert!(command.validate().is_ok());
        command.request_id = [0; 16];
        assert_eq!(command.validate(), Err(ClusterConfigError::EmptyRequestId));
    }
}
