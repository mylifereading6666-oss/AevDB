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
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::timeout;

const MAX_CLUSTER_SNAPSHOT_BYTES: usize = 64 * 1024 * 1024;
const SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;
const MAX_STAGED_SNAPSHOTS: usize = 2;

#[derive(Default)]
struct PeerServerStatsInner {
    accepted_connections: AtomicU64,
    authenticated_frames: AtomicU64,
    rejected_frames: AtomicU64,
    vote_requests: AtomicU64,
    pre_vote_requests: AtomicU64,
    append_requests: AtomicU64,
    snapshot_begins: AtomicU64,
    snapshot_chunks: AtomicU64,
    snapshot_installs: AtomicU64,
    handler_errors: AtomicU64,
}

/// Cloneable counters for peer transport health and diagnostics.
#[derive(Clone, Default)]
pub struct PeerServerStats {
    inner: Arc<PeerServerStatsInner>,
}

#[derive(Clone, Debug, Default)]
pub struct PeerServerStatsSnapshot {
    pub accepted_connections: u64,
    pub authenticated_frames: u64,
    pub rejected_frames: u64,
    pub vote_requests: u64,
    pub pre_vote_requests: u64,
    pub append_requests: u64,
    pub snapshot_begins: u64,
    pub snapshot_chunks: u64,
    pub snapshot_installs: u64,
    pub handler_errors: u64,
}

impl PeerServerStats {
    pub fn snapshot(&self) -> PeerServerStatsSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        PeerServerStatsSnapshot {
            accepted_connections: load(&self.inner.accepted_connections),
            authenticated_frames: load(&self.inner.authenticated_frames),
            rejected_frames: load(&self.inner.rejected_frames),
            vote_requests: load(&self.inner.vote_requests),
            pre_vote_requests: load(&self.inner.pre_vote_requests),
            append_requests: load(&self.inner.append_requests),
            snapshot_begins: load(&self.inner.snapshot_begins),
            snapshot_chunks: load(&self.inner.snapshot_chunks),
            snapshot_installs: load(&self.inner.snapshot_installs),
            handler_errors: load(&self.inner.handler_errors),
        }
    }
}

struct SnapshotStage {
    total_bytes: u64,
    checksum: [u8; 32],
    next_offset: u64,
    vote: Vec<u8>,
    metadata: Vec<u8>,
    bytes: Vec<u8>,
    started_at: Instant,
}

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

    async fn round_trip_frame(
        &self,
        body: PeerRequest,
        ttl: Duration,
    ) -> io::Result<PeerResponse> {
        timeout(ttl, async {
            let mut stream = TcpStream::connect(&self.address).await?;
            let request_id = self.next_request_id();
            let request = PeerFrame {
                protocol_version: 1,
                request_id,
                sender_id: self.local_node_id,
                receiver_id: self.target_node_id,
                body,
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
            Ok(response.body)
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer RPC deadline exceeded"))?
    }

    async fn round_trip(
        &self,
        method: &str,
        payload: Vec<u8>,
        ttl: Duration,
    ) -> io::Result<Vec<u8>> {
        match self.round_trip_frame(
            PeerRequest::RaftRpc { method: method.to_owned(), payload },
            ttl,
        ).await? {
            PeerResponse::RaftRpc { payload } => Ok(payload),
            PeerResponse::Rejected { code } => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("peer rejected RPC with code {code}"),
            )),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected peer response type")),
        }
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
        tokio::pin!(cancel);
        let bytes = snapshot.snapshot.into_inner();
        if bytes.len() > MAX_CLUSTER_SNAPSHOT_BYTES {
            let error = io::Error::new(io::ErrorKind::InvalidInput, "snapshot exceeds configured 64 MiB transfer limit");
            return Err(StreamingError::Network(NetworkError::new(&error)));
        }
        let transfer_id = self.next_request_id();
        let checksum: [u8; 32] = Sha256::digest(&bytes).into();
        let vote_bytes = serde_json::to_vec(&vote).map_err(|e| {
            StreamingError::Network(NetworkError::new(&e))
        })?;
        let metadata_bytes = serde_json::to_vec(&snapshot.meta).map_err(|e| {
            StreamingError::Network(NetworkError::new(&e))
        })?;
        let begin = PeerRequest::SnapshotBegin {
            transfer_id,
            total_bytes: bytes.len() as u64,
            checksum,
            vote: vote_bytes,
            metadata: metadata_bytes,
        };
        let started = tokio::select! {
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            result = self.round_trip_frame(begin, option.soft_ttl()) => result
                .map_err(|e| RPCError::Network(NetworkError::new(&e)))?,
        };
        match started {
            PeerResponse::SnapshotChunkAccepted { transfer_id: id, next_offset: 0 } if id == transfer_id => {}
            _ => {
                let error = io::Error::new(io::ErrorKind::InvalidData, "peer did not accept snapshot transfer start");
                return Err(StreamingError::Network(NetworkError::new(&error)));
            }
        }

        let mut offset = 0usize;
        while offset < bytes.len() {
            let end = (offset + SNAPSHOT_CHUNK_BYTES).min(bytes.len());
            let chunk = PeerRequest::SnapshotChunk {
                transfer_id,
                offset: offset as u64,
                total_bytes: bytes.len() as u64,
                checksum,
                final_chunk: end == bytes.len(),
                bytes: bytes[offset..end].to_vec(),
            };
            let accepted = tokio::select! {
                closed = &mut cancel => return Err(StreamingError::Closed(closed)),
                result = self.round_trip_frame(chunk, option.soft_ttl()) => result
                    .map_err(|e| RPCError::Network(NetworkError::new(&e)))?,
            };
            match accepted {
                PeerResponse::SnapshotChunkAccepted { transfer_id: id, next_offset }
                    if id == transfer_id && next_offset == end as u64 => {}
                _ => {
                    let error = io::Error::new(io::ErrorKind::InvalidData, "peer snapshot chunk offset acknowledgement mismatch");
                    return Err(StreamingError::Network(NetworkError::new(&error)));
                }
            }
            offset = end;
        }

        let installed = tokio::select! {
            closed = &mut cancel => return Err(StreamingError::Closed(closed)),
            result = self.round_trip_frame(PeerRequest::InstallSnapshot { transfer_id }, option.soft_ttl()) => result
                .map_err(|e| RPCError::Network(NetworkError::new(&e)))?,
        };
        match installed {
            PeerResponse::SnapshotInstalled { payload } => {
                let result: Result<SnapshotResponse<C>, String> = serde_json::from_slice(&payload)
                    .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
                result.map_err(|message| StreamingError::Network(NetworkError::from_string(message)))
            }
            _ => {
                let error = io::Error::new(io::ErrorKind::InvalidData, "peer did not confirm snapshot installation");
                Err(StreamingError::Network(NetworkError::new(&error)))
            }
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
    C: RaftTypeConfig<Node = BasicNode, NodeId = u64>,
    SM: RaftStateMachine<C, SnapshotData = Cursor<Vec<u8>>> + 'static,
{
    raft: Arc<Raft<C, SM>>,
    local_node_id: u64,
    registry: PeerRegistry,
    key: Arc<Vec<u8>>,
    snapshots: Arc<Mutex<BTreeMap<[u8; 16], SnapshotStage>>>,
    stats: PeerServerStats,
}

impl<C, SM> TcpRaftServer<C, SM>
where
    C: RaftTypeConfig<Node = BasicNode, NodeId = u64>,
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
            snapshots: Arc::new(Mutex::new(BTreeMap::new())),
            stats: PeerServerStats::default(),
        })
    }

    /// Return a handle for updating the peer allow-list after membership changes.
    pub fn peer_registry(&self) -> PeerRegistry {
        self.registry.clone()
    }

    pub fn stats(&self) -> PeerServerStats {
        self.stats.clone()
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
            let snapshots = Arc::clone(&self.snapshots);
            let stats = self.stats.clone();
            stats.inner.accepted_connections.fetch_add(1, Ordering::Relaxed);
            let local_id = self.local_node_id;
            tokio::spawn(async move {
                let _permit = permit;
                let _ = timeout(Duration::from_secs(20), serve_connection(stream, raft, local_id, registry, key, snapshots, stats)).await;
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
    snapshots: Arc<Mutex<BTreeMap<[u8; 16], SnapshotStage>>>,
    stats: PeerServerStats,
) -> io::Result<()>
where
    C: RaftTypeConfig<Node = BasicNode, NodeId = u64>,
    SM: RaftStateMachine<C, SnapshotData = Cursor<Vec<u8>>> + 'static,
{
    let request: PeerFrame<PeerRequest> = read_frame_async(&mut stream, &key).await?;
    stats.inner.authenticated_frames.fetch_add(1, Ordering::Relaxed);
    if request.receiver_id != local_id || !registry.contains(request.sender_id) {
        stats.inner.rejected_frames.fetch_add(1, Ordering::Relaxed);
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, "peer identity is not authorized"));
    }
    let response_body = match request.body {
        PeerRequest::RaftRpc { method, payload } => {
            match method.as_str() {
                "vote" => { stats.inner.vote_requests.fetch_add(1, Ordering::Relaxed); }
                "pre-vote" => { stats.inner.pre_vote_requests.fetch_add(1, Ordering::Relaxed); }
                "append" => { stats.inner.append_requests.fetch_add(1, Ordering::Relaxed); }
                _ => {}
            }
            let response_payload = match dispatch_rpc::<C, SM>(&raft, &method, &payload).await {
                Ok(payload) => payload,
                Err(error) => {
                    stats.inner.handler_errors.fetch_add(1, Ordering::Relaxed);
                    return Err(error);
                }
            };
            PeerResponse::RaftRpc { payload: response_payload }
        }
        PeerRequest::SnapshotBegin { transfer_id, total_bytes, checksum, vote, metadata } => {
            stats.inner.snapshot_begins.fetch_add(1, Ordering::Relaxed);
            if total_bytes == 0 || total_bytes > MAX_CLUSTER_SNAPSHOT_BYTES as u64
                || vote.len() > 1024 * 1024 || metadata.len() > 1024 * 1024 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot transfer metadata exceeds limits"));
            }
            let mut stages = snapshots.lock().map_err(|_| io::Error::other("snapshot staging lock poisoned"))?;
            stages.retain(|_, stage| stage.started_at.elapsed() < Duration::from_secs(60));
            if stages.len() >= MAX_STAGED_SNAPSHOTS || stages.contains_key(&transfer_id) {
                return Err(io::Error::new(io::ErrorKind::WouldBlock, "snapshot staging capacity reached or transfer ID reused"));
            }
            stages.insert(transfer_id, SnapshotStage {
                total_bytes,
                checksum,
                next_offset: 0,
                vote,
                metadata,
                bytes: Vec::with_capacity(total_bytes as usize),
                started_at: Instant::now(),
            });
            PeerResponse::SnapshotChunkAccepted { transfer_id, next_offset: 0 }
        }
        PeerRequest::SnapshotChunk { transfer_id, offset, total_bytes, checksum, final_chunk, bytes } => {
            stats.inner.snapshot_chunks.fetch_add(1, Ordering::Relaxed);
            if bytes.is_empty() || bytes.len() > SNAPSHOT_CHUNK_BYTES {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot chunk size is invalid"));
            }
            let mut stages = snapshots.lock().map_err(|_| io::Error::other("snapshot staging lock poisoned"))?;
            let stage = stages.get_mut(&transfer_id)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "snapshot transfer was not started"))?;
            if stage.started_at.elapsed() >= Duration::from_secs(60) {
                stages.remove(&transfer_id);
                return Err(io::Error::new(io::ErrorKind::TimedOut, "snapshot transfer expired"));
            }
            let next = offset.checked_add(bytes.len() as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "snapshot chunk offset overflow"))?;
            if offset != stage.next_offset || total_bytes != stage.total_bytes || checksum != stage.checksum
                || next > stage.total_bytes || final_chunk != (next == stage.total_bytes) {
                stages.remove(&transfer_id);
                return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot chunk sequence or metadata mismatch"));
            }
            stage.bytes.extend_from_slice(&bytes);
            stage.next_offset = next;
            PeerResponse::SnapshotChunkAccepted { transfer_id, next_offset: next }
        }
        PeerRequest::InstallSnapshot { transfer_id } => {
            stats.inner.snapshot_installs.fetch_add(1, Ordering::Relaxed);
            let stage = snapshots.lock().map_err(|_| io::Error::other("snapshot staging lock poisoned"))?
                .remove(&transfer_id)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "snapshot transfer was not found"))?;
            if stage.next_offset != stage.total_bytes || stage.bytes.len() as u64 != stage.total_bytes
                || <[u8; 32]>::from(Sha256::digest(&stage.bytes)) != stage.checksum {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot is incomplete or checksum validation failed"));
            }
            let vote: VoteOf<C> = serde_json::from_slice(&stage.vote).map_err(io::Error::other)?;
            let meta: SnapshotMetaOf<C> = serde_json::from_slice(&stage.metadata).map_err(io::Error::other)?;
            let snapshot = Snapshot { meta, snapshot: Cursor::new(stage.bytes) };
            let result = raft.install_full_snapshot(vote, snapshot).await.map_err(|e| e.to_string());
            PeerResponse::SnapshotInstalled {
                payload: serde_json::to_vec(&result).map_err(io::Error::other)?,
            }
        }
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "unsupported peer request")),
    };
    let response = PeerFrame {
        protocol_version: 1,
        request_id: request.request_id,
        sender_id: local_id,
        receiver_id: request.sender_id,
        body: response_body,
    };
    write_frame_async(&mut stream, &response, &key).await
}

async fn dispatch_rpc<C, SM>(
    raft: &Raft<C, SM>,
    method: &str,
    payload: &[u8],
) -> io::Result<Vec<u8>>
where
    C: RaftTypeConfig<Node = BasicNode, NodeId = u64>,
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
