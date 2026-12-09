//! Authenticated TCP transport that connects OpenRaft 0.10.2 RPCs to remote Raft nodes.
use crate::rpc::{
    read_frame_async, write_frame_async, PeerFrame, PeerRequest, PeerResponse,
};
use openraft::errors::{NetworkError, RPCError, ReplicationClosed, StreamingError};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::network::v2::RaftNetworkV2;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{RaftStateMachine, Snapshot};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{BasicNode, Raft, RaftTypeConfig};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::timeout;

#[derive(Clone)]
pub struct TcpNetworkFactory {
    local_node_id: u64,
    key: Arc<Vec<u8>>,
    sequence: Arc<AtomicU64>,
}

impl TcpNetworkFactory {
    pub fn new(local_node_id: u64, shared_key: Vec<u8>) -> io::Result<Self> {
        if local_node_id == 0 || shared_key.len() < 32 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local node ID must be non-zero and peer key must contain at least 32 bytes",
            ));
        }
        Ok(Self {
            local_node_id,
            key: Arc::new(shared_key),
            sequence: Arc::new(AtomicU64::new(1)),
        })
    }
}

impl<C> RaftNetworkFactory<C> for TcpNetworkFactory
where
    C: RaftTypeConfig<Node = BasicNode, NodeId = u64>,
{
    type Network = TcpPeerNetwork;

    async fn new_client(&mut self, target: C::NodeId, node: &BasicNode) -> Self::Network {
        TcpPeerNetwork {
            local_node_id: self.local_node_id,
            target_node_id: target,
            address: node.addr.clone(),
            key: Arc::clone(&self.key),
            sequence: Arc::clone(&self.sequence),
        }
    }
}

pub struct TcpPeerNetwork {
    local_node_id: u64,
    target_node_id: u64,
    address: String,
    key: Arc<Vec<u8>>,
    sequence: Arc<AtomicU64>,
}

impl TcpPeerNetwork {
    fn next_request_id(&self) -> [u8; 16] {
        let mut id = [0u8; 16];
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        id[..8].copy_from_slice(&(now ^ self.local_node_id).to_be_bytes());
        id[8..].copy_from_slice(&sequence.to_be_bytes());
        id
    }

    async fn round_trip(
        &self,
        method: &str,
        payload: Vec<u8>,
        ttl: Duration,
    ) -> io::Result<Vec<u8>> {
        timeout(ttl, async {
            let mut stream = TcpStream::connect(&self.address).await?;
            let request_id = self.next_request_id();
            let request = PeerFrame {
                protocol_version: 1,
                request_id,
                sender_id: self.local_node_id,
                receiver_id: self.target_node_id,
                body: PeerRequest::RaftRpc {
                    method: method.to_owned(),
                    payload,
                },
            };
            write_frame_async(&mut stream, &request, &self.key).await?;
            let response: PeerFrame<PeerResponse> =
                read_frame_async(&mut stream, &self.key).await?;
            if response.sender_id != self.target_node_id
                || response.receiver_id != self.local_node_id
                || response.request_id != request_id
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "peer response identity or request ID mismatch",
                ));
            }
            match response.body {
                PeerResponse::RaftRpc { payload } => Ok(payload),
                PeerResponse::Rejected { code } => Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("peer rejected RPC with code {code}"),
                )),
                _ => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected peer response type",
                )),
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer RPC deadline exceeded"))?
    }

    async fn call<C, Req, Resp>(
        &self,
        method: &str,
        request: &Req,
        option: &RPCOption,
    ) -> Result<Resp, RPCError<C>>
    where
        C: RaftTypeConfig,
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        let payload = serde_json::to_vec(request)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let bytes = self
            .round_trip(method, payload, option.soft_ttl())
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let result: Result<Resp, String> = serde_json::from_slice(&bytes)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        result.map_err(|message| {
            RPCError::Network(NetworkError::from_string(message))
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
enum AppendReply<C: RaftTypeConfig> {
    Accepted(Option<openraft::type_config::alias::LogIdOf<C>>),
    Conflict {
        log_id: openraft::type_config::alias::LogIdOf<C>,
        hint: Option<Vec<openraft::type_config::alias::LogIdOf<C>>>,
    },
    HigherVote(VoteOf<C>),
}

impl<C: RaftTypeConfig> From<AppendResult<C>> for AppendReply<C> {
    fn from(result: AppendResult<C>) -> Self {
        match result {
            Ok(log_id) => Self::Accepted(log_id),
            Err(openraft::raft::AppendError::Conflict { log_id, hint }) => Self::Conflict {
                log_id,
                hint: hint.map(|value| value.log_ids),
            },
            Err(openraft::raft::AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl<C: RaftTypeConfig> From<AppendReply<C>> for AppendResult<C> {
    fn from(reply: AppendReply<C>) -> Self {
        match reply {
            AppendReply::Accepted(log_id) => Ok(log_id),
            AppendReply::Conflict { log_id, hint } => {
                Err(openraft::raft::AppendError::Conflict {
                    log_id,
                    hint: hint.map(openraft::raft::ConflictHint::new),
                })
            }
            AppendReply::HigherVote(vote) => Err(openraft::raft::AppendError::HigherVote(vote)),
        }
    }
}

impl<C> RaftNetworkV2<C> for TcpPeerNetwork
where
    C: RaftTypeConfig<Node = BasicNode, NodeId = u64>,
{
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<C>,
        option: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        let reply: AppendReply<C> = self.call("append", &request, &option).await?;
        Ok(reply.into())
    }

    async fn vote(
        &mut self,
        request: VoteRequest<C>,
        option: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call("vote", &request, &option).await
    }

    async fn pre_vote(
        &mut self,
        request: VoteRequest<C>,
        option: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call("pre-vote", &request, &option).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let request = (vote, snapshot.meta, snapshot.snapshot.into_inner());
        tokio::pin!(cancel);
        tokio::select! {
            closed = &mut cancel => Err(StreamingError::Closed(closed)),
            result = self.call("snapshot", &request, &option) => Ok(result?),
        }
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<C>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.call("transfer-leader", &request, &option).await
    }
}


/// Cloneable allow-list for authenticated peer identities. Update it when membership changes.
#[derive(Clone, Default)]
pub struct PeerRegistry {
    allowed: Arc<RwLock<BTreeSet<u64>>>,
}

impl PeerRegistry {
    pub fn new(allowed: BTreeSet<u64>) -> Self {
        Self { allowed: Arc::new(RwLock::new(allowed)) }
    }

    pub fn allow(&self, node_id: u64) -> io::Result<()> {
        if node_id == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer ID must be non-zero"));
        }
        self.allowed.write()
            .map_err(|_| io::Error::other("peer registry lock poisoned"))?
            .insert(node_id);
        Ok(())
    }

    pub fn revoke(&self, node_id: u64) -> io::Result<()> {
        self.allowed.write()
            .map_err(|_| io::Error::other("peer registry lock poisoned"))?
            .remove(&node_id);
        Ok(())
    }

    fn contains(&self, node_id: u64) -> bool {
        self.allowed.read().is_ok_and(|allowed| allowed.contains(&node_id))
    }
}

/// TCP endpoint that authenticates peers and forwards Raft RPCs to a local OpenRaft node.
pub struct TcpRaftServer<C, SM>
where
    C: RaftTypeConfig<Node = BasicNode>,
    SM: RaftStateMachine<C, SnapshotData = Cursor<Vec<u8>>> + 'static,
{
    raft: Arc<Raft<C, SM>>,
    local_node_id: u64,
    registry: PeerRegistry,
    key: Arc<Vec<u8>>,
}

impl<C, SM> TcpRaftServer<C, SM>
where
    C: RaftTypeConfig<Node = BasicNode>,
    SM: RaftStateMachine<C, SnapshotData = Cursor<Vec<u8>>> + 'static,
{
    pub fn new(
        raft: Raft<C, SM>,
        local_node_id: u64,
        allowed_peer_ids: BTreeSet<u64>,
        shared_key: Vec<u8>,
    ) -> io::Result<Self> {
        if local_node_id == 0
            || shared_key.len() < 32
            || allowed_peer_ids.contains(&local_node_id)
            || allowed_peer_ids.contains(&0)
        {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid peer server identity or key"));
        }
        Ok(Self {
            raft: Arc::new(raft),
            local_node_id,
            registry: PeerRegistry::new(allowed_peer_ids),
            key: Arc::new(shared_key),
        })
    }

    pub async fn run(self, address: SocketAddr) -> io::Result<()> {
        let listener = TcpListener::bind(address).await?;
        let permits = Arc::new(Semaphore::new(256));
        loop {
            let (stream, _) = listener.accept().await?;
            let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let raft = Arc::clone(&self.raft);
            let registry = self.registry.clone();
            let key = Arc::clone(&self.key);
            let local_id = self.local_node_id;
            tokio::spawn(async move {
                let _permit = permit;
                let _ = timeout(Duration::from_secs(20), serve_connection(stream, raft, local_id, registry, key)).await;
            });
        }
    }
}

async fn serve_connection<C, SM>(
    mut stream: TcpStream,
    raft: Arc<Raft<C, SM>>,
    local_id: u64,
    registry: PeerRegistry,
    key: Arc<Vec<u8>>,
) -> io::Result<()>
where
    C: RaftTypeConfig<Node = BasicNode>,
    SM: RaftStateMachine<C, SnapshotData = Cursor<Vec<u8>>> + 'static,
{
    let request: PeerFrame<PeerRequest> = read_frame_async(&mut stream, &key).await?;
    if request.receiver_id != local_id || !registry.contains(request.sender_id) {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "peer identity is not authorized"));
    }
    let PeerRequest::RaftRpc { method, payload } = request.body else {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unsupported peer RPC payload"));
    };
    let response_payload = dispatch_rpc::<C, SM>(&raft, &method, &payload).await?;
    let response = PeerFrame {
        protocol_version: 1,
        request_id: request.request_id,
        sender_id: local_id,
        receiver_id: request.sender_id,
        body: PeerResponse::RaftRpc { payload: response_payload },
    };
    write_frame_async(&mut stream, &response, &key).await
}

async fn dispatch_rpc<C, SM>(
    raft: &Raft<C, SM>,
    method: &str,
    payload: &[u8],
) -> io::Result<Vec<u8>>
where
    C: RaftTypeConfig<Node = BasicNode>,
    SM: RaftStateMachine<C, SnapshotData = Cursor<Vec<u8>>> + 'static,
{
    fn decode<T: DeserializeOwned>(payload: &[u8]) -> io::Result<T> {
        serde_json::from_slice(payload).map_err(io::Error::other)
    }
    fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
        serde_json::to_vec(value).map_err(io::Error::other)
    }

    match method {
        "append" => {
            let request: AppendEntriesRequest<C> = decode(payload)?;
            let result = raft.append_entries(request).await.map(AppendReply::from).map_err(|e| e.to_string());
            encode(&result)
        }
        "vote" => {
            let request: VoteRequest<C> = decode(payload)?;
            let result = raft.vote(request).await.map_err(|e| e.to_string());
            encode(&result)
        }
        "pre-vote" => {
            let request: VoteRequest<C> = decode(payload)?;
            let result = raft.pre_vote(request).await.map_err(|e| e.to_string());
            encode(&result)
        }
        "snapshot" => {
            let (vote, meta, bytes): (VoteOf<C>, SnapshotMetaOf<C>, Vec<u8>) = decode(payload)?;
            let snapshot = Snapshot { meta, snapshot: Cursor::new(bytes) };
            let result = raft.install_full_snapshot(vote, snapshot).await.map_err(|e| e.to_string());
            encode(&result)
        }
        "transfer-leader" => {
            let request: TransferLeaderRequest<C> = decode(payload)?;
            let result = raft.handle_transfer_leader(request).await.map_err(|e| e.to_string());
            encode(&result)
        }
        _ => Err(io::Error::new(io::ErrorKind::NotFound, "unknown Raft RPC method")),
    }
}
