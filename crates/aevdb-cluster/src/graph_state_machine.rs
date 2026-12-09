//! Durable graph state machine for OpenRaft.
use crate::{ReplicatedCommand, ReplicatedResponse};
use aevdb_core::{EdgeRecord, NodeRecord};
use aevdb_graph::Graph;
use aevdb_storage::LogStore;
use futures_util::TryStreamExt;
use openraft::alias::{DefaultEntryOf, EntryPayloadOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{EntryPayload, RaftTypeConfig};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Cursor};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum GraphMutation {
    InsertNode { node: NodeRecord },
    ReplaceNode { node: NodeRecord },
    RemoveNode { id: u64 },
    InsertEdge { edge: EdgeRecord },
    ReplaceEdge { edge: EdgeRecord },
    RemoveEdge { id: u64 },
    CreatePropertyIndex { property: String },
    DropPropertyIndex { property: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SnapshotImage {
    graph: Graph,
    last_applied: Vec<u8>,
    membership: Vec<u8>,
    responses: BTreeMap<String, Vec<u8>>,
}

#[derive(Serialize, Deserialize)]
enum StateRecord {
    Apply {
        log_id: Vec<u8>,
        membership: Vec<u8>,
        mutation: Option<Vec<u8>>,
        request_id: Option<String>,
        response: Option<Vec<u8>>,
    },
    Snapshot(Vec<u8>),
}

struct Inner<C: RaftTypeConfig> {
    wal: LogStore,
    graph: Graph,
    last_applied: Option<LogIdOf<C>>,
    membership: StoredMembershipOf<C>,
    responses: BTreeMap<String, Vec<u8>>,
    current_snapshot: Option<Vec<u8>>,
}

impl<C> Inner<C>
where
    C: RaftTypeConfig<R = ReplicatedResponse, D = ReplicatedCommand>,
{
    fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut wal = LogStore::open(path).map_err(io::Error::other)?;
        let recovered = wal.take_recovered_records();
        let mut inner = Self {
            wal,
            graph: Graph::new(),
            last_applied: None,
            membership: StoredMembershipOf::<C>::default(),
            responses: BTreeMap::new(),
            current_snapshot: None,
        };
        for record in recovered {
            let decoded: StateRecord = serde_json::from_slice(&record.payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            inner.replay(decoded)?;
        }
        Ok(inner)
    }

    fn persist(&mut self, record: StateRecord) -> io::Result<()> {
        let bytes = serde_json::to_vec(&record).map_err(io::Error::other)?;
        self.wal.append(&bytes).map_err(io::Error::other)?;
        self.replay(record)
    }

    fn replay(&mut self, record: StateRecord) -> io::Result<()> {
        match record {
            StateRecord::Apply { log_id, membership, mutation, request_id, response } => {
                let id: LogIdOf<C> = serde_json::from_slice(&log_id)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let stored_membership: StoredMembershipOf<C> = serde_json::from_slice(&membership)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                if let Some(bytes) = mutation {
                    let command: GraphMutation = serde_json::from_slice(&bytes)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    apply_mutation(&mut self.graph, command)?;
                }
                if let (Some(key), Some(value)) = (request_id, response) {
                    self.responses.insert(key, value);
                }
                self.last_applied = Some(id);
                self.membership = stored_membership;
            }
            StateRecord::Snapshot(bytes) => {
                let image: SnapshotImage = serde_json::from_slice(&bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                self.graph = image.graph;
                self.last_applied = serde_json::from_slice(&image.last_applied)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                self.membership = serde_json::from_slice(&image.membership)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                self.responses = image.responses;
                self.current_snapshot = Some(bytes);
            }
        }
        Ok(())
    }

    fn checkpoint_snapshot(&mut self, bytes: Vec<u8>) -> io::Result<()> {
        let record = StateRecord::Snapshot(bytes);
        let encoded = serde_json::to_vec(&record).map_err(io::Error::other)?;
        self.wal.replace_with_snapshot(&encoded).map_err(io::Error::other)?;
        self.replay(record)
    }

    fn snapshot_bytes(&self) -> io::Result<Vec<u8>> {
        let last_applied = serde_json::to_vec(&self.last_applied).map_err(io::Error::other)?;
        let membership = serde_json::to_vec(&self.membership).map_err(io::Error::other)?;
        serde_json::to_vec(&SnapshotImage {
            graph: self.graph.clone(),
            last_applied,
            membership,
            responses: self.responses.clone(),
        }).map_err(io::Error::other)
    }
}

/// Persistent state machine: graph changes and applied Raft position share one WAL record.
pub struct GraphStateMachine<C: RaftTypeConfig> {
    inner: Arc<Mutex<Inner<C>>>,
}

impl<C: RaftTypeConfig> Clone for GraphStateMachine<C> {
    fn clone(&self) -> Self { Self { inner: Arc::clone(&self.inner) } }
}

impl<C> GraphStateMachine<C>
where
    C: RaftTypeConfig<R = ReplicatedResponse, D = ReplicatedCommand>,
{
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self { inner: Arc::new(Mutex::new(Inner::<C>::open(path)?)) })
    }

    pub fn graph_snapshot(&self) -> io::Result<Graph> {
        self.inner.lock().map(|inner| inner.graph.clone())
            .map_err(|_| io::Error::other("graph state-machine mutex poisoned"))
    }

    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, Inner<C>>> {
        self.inner.lock().map_err(|_| io::Error::other("graph state-machine mutex poisoned"))
    }
}

impl<C> RaftSnapshotBuilder<C> for GraphStateMachine<C>
where
    C: RaftTypeConfig<R = ReplicatedResponse, D = ReplicatedCommand, Payload = EntryPayloadOf<C>, Entry = DefaultEntryOf<C>>,
{
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<C, Self::SnapshotData>> {
        let mut inner = self.lock()?;
        let bytes = inner.snapshot_bytes()?;
        let meta = SnapshotMetaOf::<C> {
            last_log_id: inner.last_applied.clone(),
            last_membership: inner.membership.clone(),
        };
        inner.checkpoint_snapshot(bytes.clone())?;
        Ok(SnapshotOf::<C, Self::SnapshotData> { meta, snapshot: Cursor::new(bytes) })
    }
}

impl<C> RaftStateMachine<C> for GraphStateMachine<C>
where
    C: RaftTypeConfig<R = ReplicatedResponse, D = ReplicatedCommand, Payload = EntryPayloadOf<C>, Entry = DefaultEntryOf<C>>,
{
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogIdOf<C>>, StoredMembershipOf<C>)> {
        let inner = self.lock()?;
        Ok((inner.last_applied.clone(), inner.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: futures_util::Stream<Item = io::Result<EntryResponder<C>>> + Unpin + Send,
    {
        // Collect before locking: no synchronous mutex guard may cross an await point.
        let mut batch = Vec::new();
        while let Some(item) = entries.try_next().await? {
            batch.push(item);
        }

        let mut inner = self.lock()?;
        for (entry, responder) in batch {
            let log_id = entry.log_id();
            // A freshly initialized state machine may begin from the first
            // entry it is asked to apply (for example, after recovery from a
            // compacted log). Once an applied position exists, entries must be
            // strictly contiguous to prevent silently skipping committed work.
            if let Some(previous) = inner.last_applied.as_ref() {
                let expected_index = previous.index().checked_add(1).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "state-machine log index overflow")
                })?;
                if log_id.index() != expected_index {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("state-machine apply expected log index {expected_index}, received {}", log_id.index()),
                    ));
                }
            }
            let mut membership = inner.membership.clone();
            let mut mutation_bytes = None;
            let mut request_id = None;
            let mut response = ReplicatedResponse {
                applied_log_index: log_id.index(),
                result_payload: Vec::new(),
            };

            match entry.payload {
                EntryPayload::Blank => {}
                EntryPayload::Membership(config) => {
                    membership = StoredMembershipOf::<C>::new(Some(log_id.clone()), config);
                }
                EntryPayload::Normal(command) => {
                    command.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    let key = hex_request_id(&command.request_id);
                    request_id = Some(key.clone());
                    if let Some(cached) = inner.responses.get(&key) {
                        response = serde_json::from_slice(cached)
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    } else {
                        let mutation: GraphMutation = serde_json::from_slice(&command.payload)
                            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                        let mut candidate = inner.graph.clone();
                        apply_mutation(&mut candidate, mutation.clone())?;
                        response.result_payload = serde_json::to_vec(&(
                            candidate.node_count(),
                            candidate.edge_count(),
                        )).map_err(io::Error::other)?;
                        mutation_bytes = Some(serde_json::to_vec(&mutation).map_err(io::Error::other)?);
                    }
                }
            }

            let response_bytes = serde_json::to_vec(&response).map_err(io::Error::other)?;
            let membership_bytes = serde_json::to_vec(&membership).map_err(io::Error::other)?;
            inner.persist(StateRecord::Apply {
                log_id: serde_json::to_vec(&log_id).map_err(io::Error::other)?,
                membership: membership_bytes,
                mutation: mutation_bytes,
                request_id: request_id.clone(),
                response: request_id.map(|_| response_bytes.clone()),
            })?;
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<C>,
        snapshot: Self::SnapshotData,
    ) -> io::Result<()> {
        let bytes = snapshot.into_inner();
        let image: SnapshotImage = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let last_applied: Option<LogIdOf<C>> = serde_json::from_slice(&image.last_applied)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if last_applied != meta.last_log_id {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot log position does not match metadata"));
        }
        let current_index = self.lock()?.last_applied.as_ref().map(|id| id.index());
        let incoming_index = meta.last_log_id.as_ref().map(|id| id.index());
        if current_index.is_some_and(|current| incoming_index.is_none_or(|incoming| incoming < current)) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot would roll the state machine backwards"));
        }
        let membership: StoredMembershipOf<C> = serde_json::from_slice(&image.membership)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if membership != meta.last_membership {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "snapshot membership does not match metadata"));
        }
        self.lock()?.checkpoint_snapshot(bytes)
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<C, Self::SnapshotData>>> {
        let inner = self.lock()?;
        let Some(bytes) = inner.current_snapshot.clone() else { return Ok(None); };
        let image: SnapshotImage = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let meta = SnapshotMetaOf::<C> {
            last_log_id: serde_json::from_slice(&image.last_applied)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            last_membership: serde_json::from_slice(&image.membership)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
        };
        Ok(Some(SnapshotOf::<C, Self::SnapshotData> { meta, snapshot: Cursor::new(bytes) }))
    }
}

fn apply_mutation(graph: &mut Graph, mutation: GraphMutation) -> io::Result<()> {
    let result = match mutation {
        GraphMutation::InsertNode { node } => graph.insert_node(node).map(|_| ()),
        GraphMutation::ReplaceNode { node } => graph.replace_node(node).map(|_| ()),
        GraphMutation::RemoveNode { id } => graph.remove_node(aevdb_core::NodeId(id)).map(|_| ()),
        GraphMutation::InsertEdge { edge } => graph.insert_edge(edge).map(|_| ()),
        GraphMutation::ReplaceEdge { edge } => graph.replace_edge(edge).map(|_| ()),
        GraphMutation::RemoveEdge { id } => graph.remove_edge(aevdb_core::EdgeId(id)).map(|_| ()),
        GraphMutation::CreatePropertyIndex { property } => graph.create_property_index(&property),
        GraphMutation::DropPropertyIndex { property } => graph.drop_property_index(&property),
    };
    result.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn hex_request_id(id: &[u8; 16]) -> String {
    let mut result = String::with_capacity(32);
    for byte in id { use std::fmt::Write as _; let _ = write!(&mut result, "{byte:02x}"); }
    result
}

/// Serialize a graph mutation into a validated replicated command.
pub fn make_graph_command(request_id: [u8; 16], mutation: &GraphMutation) -> io::Result<ReplicatedCommand> {
    let payload = serde_json::to_vec(mutation).map_err(io::Error::other)?;
    let command = ReplicatedCommand {
        schema_version: ReplicatedCommand::CURRENT_SCHEMA_VERSION,
        request_id,
        payload,
    };
    command.validate().map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    Ok(command)
}
