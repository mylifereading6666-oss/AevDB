//! Embedded AevDB database API.
//!
//! Applications open a local database directory and use it directly in-process.
//! Each successful mutation is appended to the WAL and synced before the
//! in-memory graph is updated.

pub use aevdb_core::{EdgeId, EdgeRecord, NodeId, NodeRecord, Properties, Value};
pub use aevdb_graph::{Direction, Graph, GraphError, TraversalVisit};
pub mod query;
pub mod observability;
pub use observability::PersistentEventLog;
pub use query::{AevQlAccessPath, AevQlError, AevQlPlan, AevQlRow};
use aevdb_storage::{LogStore, StorageError};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_ITEMS: usize = 1_000_000;
const MAX_NESTING: usize = 64;
const MAX_COMMAND_NESTING: usize = 16;

#[derive(Debug)]
pub enum DatabaseError {
    Storage(StorageError),
    Graph(GraphError),
    InvalidCommand(&'static str),
    Poisoned,
    PostCommitInvariant(GraphError),
    Io(io::Error),
    BackupDestinationExists(PathBuf),
    BackupDestinationLocked(PathBuf),
    InvalidConfig(&'static str),
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(f, "{error}"),
            Self::Graph(error) => write!(f, "{error}"),
            Self::InvalidCommand(reason) => write!(f, "invalid database log command: {reason}"),
            Self::Poisoned => write!(f, "database is in an uncertain state; close and reopen it"),
            Self::PostCommitInvariant(error) => write!(
                f,
                "committed operation could not be applied in memory: {error}"
            ),
            Self::Io(error) => write!(f, "database file operation failed: {error}"),
            Self::BackupDestinationExists(path) => {
                write!(f, "backup destination already exists: {}", path.display())
            }
            Self::BackupDestinationLocked(path) => {
                write!(f, "backup destination is locked: {}", path.display())
            }
            Self::InvalidConfig(reason) => write!(f, "invalid database configuration: {reason}"),
        }
    }
}

impl std::error::Error for DatabaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::Graph(error) | Self::PostCommitInvariant(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::InvalidCommand(_)
            | Self::Poisoned
            | Self::BackupDestinationExists(_)
            | Self::BackupDestinationLocked(_)
            | Self::InvalidConfig(_) => None,
        }
    }
}

impl From<StorageError> for DatabaseError {
    fn from(value: StorageError) -> Self {
        Self::Storage(value)
    }
}

impl From<GraphError> for DatabaseError {
    fn from(value: GraphError) -> Self {
        Self::Graph(value)
    }
}

impl From<io::Error> for DatabaseError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

struct BackupDestinationGuard {
    path: PathBuf,
    file: Option<File>,
}

impl BackupDestinationGuard {
    fn acquire(destination: &Path) -> Result<Self, DatabaseError> {
        let mut lock_name = destination.as_os_str().to_os_string();
        lock_name.push(".lock");
        let path = PathBuf::from(lock_name);
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                return Err(DatabaseError::BackupDestinationLocked(path));
            }
            Err(error) => return Err(DatabaseError::Io(error)),
        };
        if let Err(error) = writeln!(file, "pid={}", std::process::id()) {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(DatabaseError::Io(error));
        }
        if let Err(error) = file.sync_all() {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(DatabaseError::Io(error));
        }
        Ok(Self {
            path,
            file: Some(file),
        })
    }
}

impl Drop for BackupDestinationGuard {
    fn drop(&mut self) {
        drop(self.file.take());
        let _ = fs::remove_file(&self.path);
    }
}

/// Validated resource limits for an embedded database instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseConfig {
    /// Maximum allowed depth for one graph traversal.
    pub max_traversal_depth: usize,
    /// Maximum number of mutations emitted by a single write batch.
    pub max_batch_operations: usize,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            max_traversal_depth: 1_024,
            max_batch_operations: 100_000,
        }
    }
}

impl DatabaseConfig {
    /// Validates configuration before any database files are opened.
    pub fn validate(&self) -> Result<(), DatabaseError> {
        if self.max_traversal_depth == 0 || self.max_traversal_depth > MAX_ITEMS {
            return Err(DatabaseError::InvalidConfig(
                "max_traversal_depth must be between 1 and 1,000,000",
            ));
        }
        if self.max_batch_operations == 0 || self.max_batch_operations > MAX_ITEMS {
            return Err(DatabaseError::InvalidConfig(
                "max_batch_operations must be between 1 and 1,000,000",
            ));
        }
        Ok(())
    }
}

/// Point-in-time operational counters for an open database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseStats {
    pub node_count: usize,
    pub edge_count: usize,
    pub property_index_count: usize,
    pub wal_bytes: u64,
    pub next_wal_sequence: u64,
    pub healthy: bool,
    pub recovered_wal_records: u64,
    pub committed_wal_records: u64,
    pub checkpoint_count: u64,
    pub backup_count: u64,
}

/// Structured lifecycle and durability events emitted by an open database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseEvent {
    MutationCommitted { sequence: u64, wal_bytes: u64 },
    CheckpointCompleted { wal_bytes: u64 },
    BackupCompleted { wal_bytes: u64 },
}

/// Thread-safe callback for consuming structured database events.
pub type DatabaseEventListener = Arc<dyn Fn(&DatabaseEvent) + Send + Sync + 'static>;


/// An embedded, single-process graph database backed by an append-only WAL.
///
/// This initial API is single-writer and keeps the recovered graph in memory.
/// The WAL is the durable source of truth; compaction and bounded-memory
/// checkpointing are planned follow-up work.
pub struct Database {
    graph: Graph,
    log: LogStore,
    config: DatabaseConfig,
    recovered_wal_records: u64,
    committed_wal_records: u64,
    checkpoint_count: u64,
    backup_count: u64,
    event_listener: Option<DatabaseEventListener>,
    poisoned: bool,
}

impl Database {
    /// Opens or creates a database at the given WAL file path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DatabaseError> {
        Self::open_with_config(path, DatabaseConfig::default())
    }

    /// Opens a database with explicit, validated resource limits.
    /// Configuration is validated before creating directories, lock files, or WAL files.
    pub fn open_with_config(
        path: impl AsRef<Path>,
        config: DatabaseConfig,
    ) -> Result<Self, DatabaseError> {
        config.validate()?;
        let mut log = LogStore::open(path)?;
        let recovered_records = log.take_recovered_records();
        let recovered_wal_records = recovered_records.len() as u64;
        let mut graph = Graph::new();
        for record in &recovered_records {
            let command = decode_command(&record.payload)?;
            apply_command(&mut graph, command)?;
        }
        Ok(Self {
            graph,
            log,
            config,
            recovered_wal_records,
            committed_wal_records: 0,
            checkpoint_count: 0,
            backup_count: 0,
            event_listener: None,
            poisoned: false,
        })
    }

    pub fn graph(&self) -> &Graph {
        &self.graph
    }

    pub fn node_count(&self) -> usize {
        self.graph.node_count()
    }

    pub fn edge_count(&self) -> usize {
        self.graph.edge_count()
    }

    /// Returns point-in-time graph and WAL diagnostics.
    pub fn stats(&self) -> Result<DatabaseStats, DatabaseError> {
        Ok(DatabaseStats {
            node_count: self.graph.node_count(),
            edge_count: self.graph.edge_count(),
            property_index_count: self.graph.property_index_names().count(),
            wal_bytes: self.log.file_size()?,
            next_wal_sequence: self.log.next_sequence(),
            healthy: !self.poisoned,
            recovered_wal_records: self.recovered_wal_records,
            committed_wal_records: self.committed_wal_records,
            checkpoint_count: self.checkpoint_count,
            backup_count: self.backup_count,
        })
    }

    /// Installs a callback for structured durability and lifecycle events.
    /// The callback is invoked synchronously after the corresponding operation succeeds.
    pub fn set_event_listener(&mut self, listener: DatabaseEventListener) {
        self.event_listener = Some(listener);
    }

    fn emit_event(&self, event: DatabaseEvent) {
        if let Some(listener) = &self.event_listener {
            let _ = catch_unwind(AssertUnwindSafe(|| listener(&event)));
        }
    }

    pub fn get_node(&self, id: NodeId) -> Option<&NodeRecord> {
        self.graph.get_node(id)
    }

    pub fn get_edge(&self, id: EdgeId) -> Option<&EdgeRecord> {
        self.graph.get_edge(id)
    }

    pub fn find_nodes_with_label(&self, label: &str) -> Vec<&NodeRecord> {
        self.graph.nodes_with_label(label)
    }

    pub fn find_nodes_by_property(
        &self,
        property: &str,
        value: &Value,
    ) -> Result<Vec<&NodeRecord>, GraphError> {
        self.graph.find_nodes_by_property(property, value)
    }

    pub fn find_edges_by_type(&self, relationship: &str) -> Vec<&EdgeRecord> {
        self.graph.edges_of_type(relationship)
    }

    /// Executes the supported read-only AevQL subset and returns matching node records.
    pub fn execute_aevql(&self, source: &str) -> Result<Vec<NodeRecord>, AevQlError> {
        query::execute(&self.graph, source)
    }

    /// Executes AevQL and preserves projected fields and edge-match aliases.
    pub fn execute_aevql_rows(&self, source: &str) -> Result<Vec<AevQlRow>, AevQlError> {
        query::execute_rows(&self.graph, source)
    }

    pub fn traverse(
        &self,
        start: NodeId,
        direction: Direction,
        relationship: Option<&str>,
        max_depth: usize,
    ) -> Result<Vec<TraversalVisit>, GraphError> {
        if max_depth > self.config.max_traversal_depth {
            return Err(GraphError::TraversalDepthExceeded {
                requested: max_depth,
                maximum: self.config.max_traversal_depth,
            });
        }
        self.graph
            .traverse(start, direction, relationship, max_depth)
    }

    pub fn insert_node(&mut self, node: NodeRecord) -> Result<(), DatabaseError> {
        self.commit(Command::PutNode(node))
    }

    pub fn insert_edge(&mut self, edge: EdgeRecord) -> Result<(), DatabaseError> {
        self.commit(Command::PutEdge(edge))
    }

    pub fn create_property_index(
        &mut self,
        property: impl Into<String>,
    ) -> Result<(), DatabaseError> {
        self.commit(Command::CreatePropertyIndex(property.into()))
    }

    pub fn drop_property_index(
        &mut self,
        property: impl Into<String>,
    ) -> Result<(), DatabaseError> {
        self.commit(Command::DropPropertyIndex(property.into()))
    }

    pub fn replace_node(&mut self, node: NodeRecord) -> Result<NodeRecord, DatabaseError> {
        let previous = self
            .graph
            .get_node(node.id())
            .cloned()
            .ok_or(GraphError::NodeNotFound(node.id()))?;
        self.commit(Command::ReplaceNode(node))?;
        Ok(previous)
    }

    pub fn replace_edge(&mut self, edge: EdgeRecord) -> Result<EdgeRecord, DatabaseError> {
        let previous = self
            .graph
            .get_edge(edge.id())
            .cloned()
            .ok_or(GraphError::EdgeNotFound(edge.id()))?;
        self.commit(Command::ReplaceEdge(edge))?;
        Ok(previous)
    }

    pub fn remove_node(&mut self, id: NodeId) -> Result<NodeRecord, DatabaseError> {
        let removed = self
            .graph
            .get_node(id)
            .cloned()
            .ok_or(GraphError::NodeNotFound(id))?;
        self.commit(Command::RemoveNode(id))?;
        Ok(removed)
    }

    pub fn remove_edge(&mut self, id: EdgeId) -> Result<EdgeRecord, DatabaseError> {
        let removed = self
            .graph
            .get_edge(id)
            .cloned()
            .ok_or(GraphError::EdgeNotFound(id))?;
        self.commit(Command::RemoveEdge(id))?;
        Ok(removed)
    }

    /// Applies multiple graph mutations as one durable WAL record.
    ///
    /// The batch is stored as one WAL record containing ordered mutations.
    /// The current implementation clones and diffs the graph (O(graph size)
    /// CPU/memory), while WAL write amplification is proportional to changes.
    pub fn write_batch<T>(
        &mut self,
        operation: impl FnOnce(&mut Graph) -> Result<T, GraphError>,
    ) -> Result<T, DatabaseError> {
        let mut candidate = self.graph.clone();
        let result = operation(&mut candidate)?;
        let commands = diff_graphs(&self.graph, &candidate);
        if commands.len() > self.config.max_batch_operations {
            return Err(DatabaseError::InvalidConfig(
                "write batch exceeds max_batch_operations",
            ));
        }
        if !commands.is_empty() {
            self.commit_candidate(Command::Batch(commands), candidate)?;
        }
        Ok(result)
    }

    pub fn sync(&mut self) -> Result<(), DatabaseError> {
        self.ensure_healthy()?;
        if let Err(error) = self.log.sync() {
            self.poisoned = true;
            return Err(error.into());
        }
        Ok(())
    }

    /// Syncs the WAL and releases the database lock by consuming the handle.
    pub fn close(mut self) -> Result<(), DatabaseError> {
        self.sync()?;
        Ok(())
    }

    /// Compacts the WAL to one durable snapshot of the current graph.
    /// The database remains open and subsequent writes continue at sequence 2.
    pub fn checkpoint(&mut self) -> Result<(), DatabaseError> {
        self.ensure_healthy()?;
        let nodes = self.graph.nodes().cloned().collect();
        let edges = self.graph.edges().cloned().collect();
        let indexes = self
            .graph
            .property_index_names()
            .map(str::to_owned)
            .collect();
        let payload = encode_command(&Command::SnapshotWithIndexes(nodes, edges, indexes))?;
        if let Err(error) = self.log.replace_with_snapshot(&payload) {
            if matches!(&error, StorageError::Io(_) | StorageError::Poisoned) {
                self.poisoned = true;
            }
            return Err(error.into());
        }
        self.checkpoint_count = self.checkpoint_count.saturating_add(1);
        let wal_bytes = self.log.file_size()?;
        self.emit_event(DatabaseEvent::CheckpointCompleted { wal_bytes });
        Ok(())
    }

    /// Creates a consistent copy of the current WAL at a new destination.
    /// The destination must not already exist. The copied WAL can be opened
    /// with Database::open as a restored database.
    pub fn backup_to(&mut self, destination: impl AsRef<Path>) -> Result<(), DatabaseError> {
        self.sync()?;
        let destination = destination.as_ref();
        if destination.exists() {
            return Err(DatabaseError::BackupDestinationExists(
                destination.to_path_buf(),
            ));
        }
        if let Some(parent) = destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        let _destination_lock = BackupDestinationGuard::acquire(destination)?;
        if destination.exists() {
            return Err(DatabaseError::BackupDestinationExists(
                destination.to_path_buf(),
            ));
        }

        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| DatabaseError::InvalidCommand("system clock is before the Unix epoch"))?
            .as_nanos();
        let mut temporary_name = destination.as_os_str().to_os_string();
        temporary_name.push(format!(".tmp-{}-{nonce}", std::process::id()));
        let temporary = PathBuf::from(temporary_name);

        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        let result = (|| -> Result<(), DatabaseError> {
            let mut source = File::open(self.log.path())?;
            io::copy(&mut source, &mut output)?;
            output.sync_all()?;
            drop(output);
            if destination.exists() {
                return Err(DatabaseError::BackupDestinationExists(
                    destination.to_path_buf(),
                ));
            }
            fs::rename(&temporary, destination)?;
            Ok(())
        })();

        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        self.backup_count = self.backup_count.saturating_add(1);
        let wal_bytes = fs::metadata(destination).map(|metadata| metadata.len()).unwrap_or(0);
        self.emit_event(DatabaseEvent::BackupCompleted { wal_bytes });
        Ok(())
    }

    fn ensure_healthy(&self) -> Result<(), DatabaseError> {
        if self.poisoned {
            Err(DatabaseError::Poisoned)
        } else {
            Ok(())
        }
    }

    fn commit(&mut self, command: Command) -> Result<(), DatabaseError> {
        self.ensure_healthy()?;
        validate_command(&self.graph, &command)?;
        let payload = encode_command(&command)?;
        if let Err(error) = self.log.append(&payload) {
            if matches!(&error, StorageError::Io(_) | StorageError::Poisoned) {
                self.poisoned = true;
            }
            return Err(error.into());
        }
        self.committed_wal_records = self.committed_wal_records.saturating_add(1);
        let sequence = self.log.next_sequence().saturating_sub(1);
        if let Err(error) = apply_command(&mut self.graph, command) {
            self.poisoned = true;
            return Err(DatabaseError::PostCommitInvariant(error));
        }
        let wal_bytes = self.log.file_size().unwrap_or(0);
        self.emit_event(DatabaseEvent::MutationCommitted { sequence, wal_bytes });
        Ok(())
    }

    fn commit_candidate(
        &mut self,
        command: Command,
        candidate: Graph,
    ) -> Result<(), DatabaseError> {
        self.ensure_healthy()?;
        let payload = encode_command(&command)?;
        if let Err(error) = self.log.append(&payload) {
            if matches!(error, StorageError::Io(_) | StorageError::Poisoned) {
                self.poisoned = true;
            }
            return Err(error.into());
        }
        self.committed_wal_records = self.committed_wal_records.saturating_add(1);
        let sequence = self.log.next_sequence().saturating_sub(1);
        self.graph = candidate;
        let wal_bytes = self.log.file_size().unwrap_or(0);
        self.emit_event(DatabaseEvent::MutationCommitted { sequence, wal_bytes });
        Ok(())
    }
}

#[derive(Clone)]
enum Command {
    PutNode(NodeRecord),
    PutEdge(EdgeRecord),
    ReplaceNode(NodeRecord),
    ReplaceEdge(EdgeRecord),
    Snapshot(Vec<NodeRecord>, Vec<EdgeRecord>),
    SnapshotWithIndexes(Vec<NodeRecord>, Vec<EdgeRecord>, Vec<String>),
    Batch(Vec<Command>),
    CreatePropertyIndex(String),
    DropPropertyIndex(String),
    RemoveNode(NodeId),
    RemoveEdge(EdgeId),
}

fn diff_graphs(before: &Graph, after: &Graph) -> Vec<Command> {
    let mut commands = Vec::new();

    // Remove changed or deleted edges before deleting nodes or inserting replacements.
    for old_edge in before.edges() {
        match after.get_edge(old_edge.id()) {
            Some(new_edge) if new_edge == old_edge => {}
            _ => commands.push(Command::RemoveEdge(old_edge.id())),
        }
    }

    // Drop indexes before changing records; newly requested indexes are built last.
    for property in before.property_index_names() {
        if !after.has_property_index(property) {
            commands.push(Command::DropPropertyIndex(property.to_owned()));
        }
    }

    for old_node in before.nodes() {
        if after.get_node(old_node.id()).is_none() {
            commands.push(Command::RemoveNode(old_node.id()));
        }
    }

    for new_node in after.nodes() {
        match before.get_node(new_node.id()) {
            None => commands.push(Command::PutNode(new_node.clone())),
            Some(old_node) if old_node != new_node => {
                commands.push(Command::ReplaceNode(new_node.clone()));
            }
            Some(_) => {}
        }
    }

    for new_edge in after.edges() {
        match before.get_edge(new_edge.id()) {
            None => commands.push(Command::PutEdge(new_edge.clone())),
            Some(old_edge) if old_edge != new_edge => {
                commands.push(Command::PutEdge(new_edge.clone()));
            }
            Some(_) => {}
        }
    }

    for property in after.property_index_names() {
        if !before.has_property_index(property) {
            commands.push(Command::CreatePropertyIndex(property.to_owned()));
        }
    }

    commands
}

fn validate_command(graph: &Graph, command: &Command) -> Result<(), GraphError> {
    match command {
        Command::PutNode(node) => {
            if graph.get_node(node.id()).is_some() {
                return Err(GraphError::DuplicateNode(node.id()));
            }
        }
        Command::PutEdge(edge) => {
            if graph.get_edge(edge.id()).is_some() {
                return Err(GraphError::DuplicateEdge(edge.id()));
            }
            if graph.get_node(edge.source()).is_none() {
                return Err(GraphError::NodeNotFound(edge.source()));
            }
            if graph.get_node(edge.target()).is_none() {
                return Err(GraphError::NodeNotFound(edge.target()));
            }
        }
        Command::ReplaceNode(node) => {
            if graph.get_node(node.id()).is_none() {
                return Err(GraphError::NodeNotFound(node.id()));
            }
        }
        Command::ReplaceEdge(edge) => {
            if graph.get_node(edge.source()).is_none() {
                return Err(GraphError::NodeNotFound(edge.source()));
            }
            if graph.get_node(edge.target()).is_none() {
                return Err(GraphError::NodeNotFound(edge.target()));
            }
            if graph.get_edge(edge.id()).is_none() {
                return Err(GraphError::EdgeNotFound(edge.id()));
            }
        }
        Command::RemoveNode(id) => {
            if graph.get_node(*id).is_none() {
                return Err(GraphError::NodeNotFound(*id));
            }
        }
        Command::RemoveEdge(id) => {
            if graph.get_edge(*id).is_none() {
                return Err(GraphError::EdgeNotFound(*id));
            }
        }
        Command::Snapshot(_, _) | Command::SnapshotWithIndexes(_, _, _) => {}
        Command::Batch(commands) => {
            let mut candidate = graph.clone();
            for command in commands {
                validate_command(&candidate, command)?;
                apply_command(&mut candidate, command.clone())?;
            }
        }
        Command::CreatePropertyIndex(property) => {
            if property.is_empty() || property.contains('\0') {
                return Err(GraphError::InvalidPropertyIndexKey);
            }
            if graph.has_property_index(property) {
                return Err(GraphError::PropertyIndexExists(property.clone()));
            }
        }
        Command::DropPropertyIndex(property) => {
            if !graph.has_property_index(property) {
                return Err(GraphError::PropertyIndexNotFound(property.clone()));
            }
        }
    }
    Ok(())
}

fn apply_command(graph: &mut Graph, command: Command) -> Result<(), GraphError> {
    match command {
        Command::PutNode(node) => graph.insert_node(node)?,
        Command::PutEdge(edge) => graph.insert_edge(edge)?,
        Command::ReplaceNode(node) => {
            graph.replace_node(node)?;
        }
        Command::ReplaceEdge(edge) => {
            graph.replace_edge(edge)?;
        }
        Command::Snapshot(nodes, edges) => {
            *graph = Graph::new();
            for node in nodes {
                graph.insert_node(node)?;
            }
            for edge in edges {
                graph.insert_edge(edge)?;
            }
        }
        Command::SnapshotWithIndexes(nodes, edges, indexes) => {
            *graph = Graph::new();
            for node in nodes {
                graph.insert_node(node)?;
            }
            for edge in edges {
                graph.insert_edge(edge)?;
            }
            for property in indexes {
                graph.create_property_index(&property)?;
            }
        }
        Command::Batch(commands) => {
            let mut candidate = graph.clone();
            for command in commands {
                apply_command(&mut candidate, command)?;
            }
            *graph = candidate;
        }
        Command::CreatePropertyIndex(property) => {
            graph.create_property_index(&property)?;
        }
        Command::DropPropertyIndex(property) => {
            graph.drop_property_index(&property)?;
        }
        Command::RemoveNode(id) => {
            graph.remove_node(id)?;
        }
        Command::RemoveEdge(id) => {
            graph.remove_edge(id)?;
        }
    }
    Ok(())
}

fn encode_command(command: &Command) -> Result<Vec<u8>, DatabaseError> {
    let mut encoder = Encoder::default();
    encoder.command(command, 0)?;
    Ok(encoder.bytes)
}

fn decode_command(bytes: &[u8]) -> Result<Command, DatabaseError> {
    let mut decoder = Decoder { bytes, offset: 0 };
    let command = decoder.command(0)?;
    if decoder.offset != bytes.len() {
        return Err(DatabaseError::InvalidCommand("trailing bytes"));
    }
    Ok(command)
}

#[derive(Default)]
struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    fn command(&mut self, command: &Command, depth: usize) -> Result<(), DatabaseError> {
        if depth > MAX_COMMAND_NESTING {
            return Err(DatabaseError::InvalidCommand(
                "command nesting limit exceeded",
            ));
        }
        match command {
            Command::PutNode(node) => {
                self.byte(1);
                self.node(node)?;
            }
            Command::PutEdge(edge) => {
                self.byte(2);
                self.edge(edge)?;
            }
            Command::RemoveNode(id) => {
                self.byte(3);
                self.u64(id.0);
            }
            Command::RemoveEdge(id) => {
                self.byte(4);
                self.u64(id.0);
            }
            Command::ReplaceNode(node) => {
                self.byte(5);
                self.node(node)?;
            }
            Command::ReplaceEdge(edge) => {
                self.byte(6);
                self.edge(edge)?;
            }
            Command::Snapshot(nodes, edges) => {
                self.byte(7);
                self.count(nodes.len())?;
                for node in nodes {
                    self.node(node)?;
                }
                self.count(edges.len())?;
                for edge in edges {
                    self.edge(edge)?;
                }
            }
            Command::CreatePropertyIndex(property) => {
                self.byte(8);
                self.string(property)?;
            }
            Command::DropPropertyIndex(property) => {
                self.byte(9);
                self.string(property)?;
            }
            Command::SnapshotWithIndexes(nodes, edges, indexes) => {
                self.byte(10);
                self.count(nodes.len())?;
                for node in nodes {
                    self.node(node)?;
                }
                self.count(edges.len())?;
                for edge in edges {
                    self.edge(edge)?;
                }
                self.count(indexes.len())?;
                for property in indexes {
                    self.string(property)?;
                }
            }
            Command::Batch(commands) => {
                self.byte(11);
                self.count(commands.len())?;
                for command in commands {
                    self.command(command, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    fn byte(&mut self, value: u8) {
        self.bytes.push(value);
    }

    fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn string(&mut self, value: &str) -> Result<(), DatabaseError> {
        self.blob(value.as_bytes())
    }

    fn blob(&mut self, value: &[u8]) -> Result<(), DatabaseError> {
        let len = u32::try_from(value.len())
            .map_err(|_| DatabaseError::InvalidCommand("field exceeds encoding limit"))?;
        self.u32(len);
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn node(&mut self, node: &NodeRecord) -> Result<(), DatabaseError> {
        self.u64(node.id().0);
        self.count(node.labels().len())?;
        for label in node.labels() {
            self.string(label)?;
        }
        self.properties(node.properties())
    }

    fn edge(&mut self, edge: &EdgeRecord) -> Result<(), DatabaseError> {
        self.u64(edge.id().0);
        self.u64(edge.source().0);
        self.u64(edge.target().0);
        self.string(edge.relationship())?;
        self.properties(edge.properties())
    }

    fn count(&mut self, count: usize) -> Result<(), DatabaseError> {
        if count > MAX_ITEMS {
            return Err(DatabaseError::InvalidCommand("too many collection items"));
        }
        self.u32(count as u32);
        Ok(())
    }

    fn properties(&mut self, properties: &Properties) -> Result<(), DatabaseError> {
        self.count(properties.len())?;
        for (key, value) in properties {
            self.string(key)?;
            self.value(value, 0)?;
        }
        Ok(())
    }

    fn value(&mut self, value: &Value, depth: usize) -> Result<(), DatabaseError> {
        if depth > MAX_NESTING {
            return Err(DatabaseError::InvalidCommand(
                "property nesting limit exceeded",
            ));
        }
        match value {
            Value::Null => self.byte(0),
            Value::Bool(value) => {
                self.byte(1);
                self.byte(u8::from(*value));
            }
            Value::Int(value) => {
                self.byte(2);
                self.bytes.extend_from_slice(&value.to_le_bytes());
            }
            Value::Float(value) => {
                if !value.is_finite() {
                    return Err(DatabaseError::InvalidCommand("non-finite float"));
                }
                self.byte(3);
                self.u64(value.to_bits());
            }
            Value::String(value) => {
                self.byte(4);
                self.string(value)?;
            }
            Value::Bytes(value) => {
                self.byte(5);
                self.blob(value)?;
            }
            Value::Array(values) => {
                self.byte(6);
                self.count(values.len())?;
                for value in values {
                    self.value(value, depth + 1)?;
                }
            }
            Value::Object(values) => {
                self.byte(7);
                self.count(values.len())?;
                for (key, value) in values {
                    self.string(key)?;
                    self.value(value, depth + 1)?;
                }
            }
        }
        Ok(())
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Decoder<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], DatabaseError> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or(DatabaseError::InvalidCommand("length overflow"))?;
        if end > self.bytes.len() {
            return Err(DatabaseError::InvalidCommand("truncated command"));
        }
        let slice = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(slice)
    }

    fn byte(&mut self) -> Result<u8, DatabaseError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, DatabaseError> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().expect("fixed integer slice"),
        ))
    }

    fn u64(&mut self) -> Result<u64, DatabaseError> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("fixed integer slice"),
        ))
    }

    fn i64(&mut self) -> Result<i64, DatabaseError> {
        Ok(i64::from_le_bytes(
            self.take(8)?.try_into().expect("fixed integer slice"),
        ))
    }

    fn blob(&mut self) -> Result<Vec<u8>, DatabaseError> {
        let len = self.u32()? as usize;
        if len > 64 * 1024 * 1024 {
            return Err(DatabaseError::InvalidCommand(
                "field exceeds decoding limit",
            ));
        }
        Ok(self.take(len)?.to_vec())
    }

    fn string(&mut self) -> Result<String, DatabaseError> {
        String::from_utf8(self.blob()?)
            .map_err(|_| DatabaseError::InvalidCommand("invalid UTF-8 string"))
    }

    fn count(&mut self) -> Result<usize, DatabaseError> {
        let count = self.u32()? as usize;
        if count > MAX_ITEMS {
            return Err(DatabaseError::InvalidCommand(
                "collection item limit exceeded",
            ));
        }
        Ok(count)
    }

    fn command(&mut self, depth: usize) -> Result<Command, DatabaseError> {
        if depth > MAX_COMMAND_NESTING {
            return Err(DatabaseError::InvalidCommand(
                "command nesting limit exceeded",
            ));
        }
        match self.byte()? {
            1 => Ok(Command::PutNode(self.node()?)),
            2 => Ok(Command::PutEdge(self.edge()?)),
            3 => Ok(Command::RemoveNode(NodeId(self.u64()?))),
            4 => Ok(Command::RemoveEdge(EdgeId(self.u64()?))),
            5 => Ok(Command::ReplaceNode(self.node()?)),
            6 => Ok(Command::ReplaceEdge(self.edge()?)),
            7 => {
                let node_count = self.count()?;
                let mut nodes = Vec::with_capacity(node_count);
                for _ in 0..node_count {
                    nodes.push(self.node()?);
                }
                let edge_count = self.count()?;
                let mut edges = Vec::with_capacity(edge_count);
                for _ in 0..edge_count {
                    edges.push(self.edge()?);
                }
                Ok(Command::Snapshot(nodes, edges))
            }
            8 => Ok(Command::CreatePropertyIndex(self.string()?)),
            9 => Ok(Command::DropPropertyIndex(self.string()?)),
            10 => {
                let node_count = self.count()?;
                let mut nodes = Vec::with_capacity(node_count);
                for _ in 0..node_count {
                    nodes.push(self.node()?);
                }
                let edge_count = self.count()?;
                let mut edges = Vec::with_capacity(edge_count);
                for _ in 0..edge_count {
                    edges.push(self.edge()?);
                }
                let index_count = self.count()?;
                let mut indexes = Vec::with_capacity(index_count);
                for _ in 0..index_count {
                    indexes.push(self.string()?);
                }
                Ok(Command::SnapshotWithIndexes(nodes, edges, indexes))
            }
            11 => {
                let count = self.count()?;
                let mut commands = Vec::with_capacity(count);
                for _ in 0..count {
                    commands.push(self.command(depth + 1)?);
                }
                Ok(Command::Batch(commands))
            }
            _ => Err(DatabaseError::InvalidCommand("unknown command tag")),
        }
    }

    fn node(&mut self) -> Result<NodeRecord, DatabaseError> {
        let id = NodeId(self.u64()?);
        let label_count = self.count()?;
        let mut labels = Vec::with_capacity(label_count);
        for _ in 0..label_count {
            labels.push(self.string()?);
        }
        let properties = self.properties()?;
        NodeRecord::new(id, labels, properties)
            .map_err(|_| DatabaseError::InvalidCommand("invalid node record"))
    }

    fn edge(&mut self) -> Result<EdgeRecord, DatabaseError> {
        let id = EdgeId(self.u64()?);
        let source = NodeId(self.u64()?);
        let target = NodeId(self.u64()?);
        let relationship = self.string()?;
        let properties = self.properties()?;
        EdgeRecord::new(id, source, target, relationship, properties)
            .map_err(|_| DatabaseError::InvalidCommand("invalid edge record"))
    }

    fn properties(&mut self) -> Result<Properties, DatabaseError> {
        let count = self.count()?;
        let mut properties = BTreeMap::new();
        for _ in 0..count {
            let key = self.string()?;
            let value = self.value(0)?;
            if properties.insert(key, value).is_some() {
                return Err(DatabaseError::InvalidCommand("duplicate property key"));
            }
        }
        Ok(properties)
    }

    fn value(&mut self, depth: usize) -> Result<Value, DatabaseError> {
        if depth > MAX_NESTING {
            return Err(DatabaseError::InvalidCommand(
                "property nesting limit exceeded",
            ));
        }
        match self.byte()? {
            0 => Ok(Value::Null),
            1 => match self.byte()? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                _ => Err(DatabaseError::InvalidCommand("invalid boolean value")),
            },
            2 => Ok(Value::Int(self.i64()?)),
            3 => {
                let value = f64::from_bits(self.u64()?);
                if !value.is_finite() {
                    return Err(DatabaseError::InvalidCommand("non-finite float"));
                }
                Ok(Value::Float(value))
            }
            4 => Ok(Value::String(self.string()?)),
            5 => Ok(Value::Bytes(self.blob()?)),
            6 => {
                let count = self.count()?;
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(self.value(depth + 1)?);
                }
                Ok(Value::Array(values))
            }
            7 => {
                let count = self.count()?;
                let mut values = BTreeMap::new();
                for _ in 0..count {
                    let key = self.string()?;
                    let value = self.value(depth + 1)?;
                    if values.insert(key, value).is_some() {
                        return Err(DatabaseError::InvalidCommand("duplicate object key"));
                    }
                }
                Ok(Value::Object(values))
            }
            _ => Err(DatabaseError::InvalidCommand("unknown property value tag")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_wal() -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("aevdb-db-{nonce}"));
        fs::create_dir_all(&dir).unwrap();
        dir.join("database.wal")
    }

    #[test]
    fn persists_graph_records_across_reopen() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            let mut properties = Properties::new();
            properties.insert("name".to_owned(), Value::String("AevDB".to_owned()));
            properties.insert("rank".to_owned(), Value::Int(1));
            properties.insert("active".to_owned(), Value::Bool(true));
            properties.insert("ratio".to_owned(), Value::Float(1.25));
            properties.insert("payload".to_owned(), Value::Bytes(vec![0, 1, 2, 255]));
            properties.insert(
                "tags".to_owned(),
                Value::Array(vec![Value::Null, Value::String("graph".to_owned())]),
            );
            properties.insert(
                "metadata".to_owned(),
                Value::Object(BTreeMap::from([(
                    "source".to_owned(),
                    Value::String("test".to_owned()),
                )])),
            );
            db.insert_node(
                NodeRecord::new(NodeId(1), vec!["Project".to_owned()], properties).unwrap(),
            )
            .unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(2), vec!["Component".to_owned()], Properties::new())
                    .unwrap(),
            )
            .unwrap();
            db.insert_edge(
                EdgeRecord::new(
                    EdgeId(1),
                    NodeId(1),
                    NodeId(2),
                    "CONTAINS",
                    Properties::new(),
                )
                .unwrap(),
            )
            .unwrap();
        }
        let db = Database::open(&path).unwrap();
        assert_eq!(db.graph().node_count(), 2);
        assert_eq!(db.graph().edge_count(), 1);
        let restored = db.graph().get_node(NodeId(1)).unwrap();
        assert_eq!(
            restored.properties().get("name"),
            Some(&Value::String("AevDB".to_owned()))
        );
        assert_eq!(
            restored.properties().get("active"),
            Some(&Value::Bool(true))
        );
        assert_eq!(
            restored.properties().get("ratio"),
            Some(&Value::Float(1.25))
        );
        assert_eq!(
            restored.properties().get("payload"),
            Some(&Value::Bytes(vec![0, 1, 2, 255]))
        );
        assert_eq!(
            restored.properties().get("tags"),
            Some(&Value::Array(vec![
                Value::Null,
                Value::String("graph".to_owned()),
            ]))
        );
        assert_eq!(
            restored.properties().get("metadata"),
            Some(&Value::Object(BTreeMap::from([(
                "source".to_owned(),
                Value::String("test".to_owned()),
            )])))
        );
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn legacy_snapshot_command_without_property_indexes_still_decodes() {
        let node =
            NodeRecord::new(NodeId(9), vec!["Legacy".to_owned()], Properties::new()).unwrap();
        let payload = encode_command(&Command::Snapshot(vec![node], Vec::new())).unwrap();
        let command = decode_command(&payload).unwrap();
        let mut graph = Graph::new();
        apply_command(&mut graph, command).unwrap();
        assert_eq!(graph.node_count(), 1);
        assert!(graph.nodes_with_label("Legacy").len() == 1);
    }

    #[test]
    fn explicit_close_syncs_and_releases_database_lock() {
        let path = temp_wal();
        let mut db = Database::open(&path).unwrap();
        db.insert_node(
            NodeRecord::new(NodeId(31), Vec::<String>::new(), Properties::new()).unwrap(),
        )
        .unwrap();
        db.close().unwrap();

        let reopened = Database::open(&path).unwrap();
        assert_eq!(reopened.node_count(), 1);
        drop(reopened);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn sustained_batch_workload_survives_checkpoint_and_reopen() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            db.write_batch(|graph| {
                for id in 1..=300u64 {
                    graph.insert_node(
                        NodeRecord::new(NodeId(id), vec!["Workload".to_owned()], Properties::new())
                            .unwrap(),
                    )?;
                }
                for id in 1..300u64 {
                    graph.insert_edge(
                        EdgeRecord::new(
                            EdgeId(id),
                            NodeId(id),
                            NodeId(id + 1),
                            "NEXT",
                            Properties::new(),
                        )
                        .unwrap(),
                    )?;
                }
                Ok(())
            })
            .unwrap();

            assert_eq!(db.node_count(), 300);
            assert_eq!(db.edge_count(), 299);
            assert_eq!(
                db.traverse(NodeId(1), Direction::Outgoing, Some("NEXT"), 10,)
                    .unwrap()
                    .len(),
                11
            );

            db.checkpoint().unwrap();
            db.insert_node(
                NodeRecord::new(
                    NodeId(301),
                    vec!["AfterCheckpoint".to_owned()],
                    Properties::new(),
                )
                .unwrap(),
            )
            .unwrap();
            db.close().unwrap();
        }

        let db = Database::open(&path).unwrap();
        assert_eq!(db.node_count(), 301);
        assert_eq!(db.edge_count(), 299);
        assert_eq!(db.find_nodes_with_label("AfterCheckpoint").len(), 1);
        assert!(db.stats().unwrap().healthy);
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn stats_report_graph_and_wal_state_and_update_after_checkpoint() {
        let path = temp_wal();
        let mut db = Database::open(&path).unwrap();
        let empty = db.stats().unwrap();
        assert_eq!(empty.node_count, 0);
        assert_eq!(empty.edge_count, 0);
        assert_eq!(empty.property_index_count, 0);
        assert!(empty.wal_bytes >= 12);
        assert_eq!(empty.next_wal_sequence, 1);
        assert!(empty.healthy);

        db.insert_node(
            NodeRecord::new(NodeId(77), vec!["MetricTest".to_owned()], Properties::new()).unwrap(),
        )
        .unwrap();
        db.create_property_index("metric").unwrap();
        let populated = db.stats().unwrap();
        assert_eq!(populated.node_count, 1);
        assert_eq!(populated.property_index_count, 1);
        assert_eq!(populated.next_wal_sequence, 3);
        assert!(populated.wal_bytes > empty.wal_bytes);

        db.checkpoint().unwrap();
        let checkpointed = db.stats().unwrap();
        assert_eq!(checkpointed.node_count, 1);
        assert_eq!(checkpointed.property_index_count, 1);
        assert_eq!(checkpointed.next_wal_sequence, 2);
        assert!(checkpointed.healthy);
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn public_read_api_queries_indexed_graph_data() {
        let path = temp_wal();
        let mut db = Database::open(&path).unwrap();
        db.create_property_index("name").unwrap();
        let mut properties = Properties::new();
        properties.insert("name".to_owned(), Value::String("AevDB".to_owned()));
        db.insert_node(
            NodeRecord::new(NodeId(5), vec!["Database".to_owned()], properties).unwrap(),
        )
        .unwrap();
        db.insert_node(
            NodeRecord::new(NodeId(6), Vec::<String>::new(), Properties::new()).unwrap(),
        )
        .unwrap();
        db.insert_edge(
            EdgeRecord::new(
                EdgeId(2),
                NodeId(5),
                NodeId(6),
                "CONNECTS",
                Properties::new(),
            )
            .unwrap(),
        )
        .unwrap();

        assert_eq!(db.node_count(), 2);
        assert_eq!(db.edge_count(), 1);
        assert!(db.get_node(NodeId(5)).is_some());
        assert!(db.get_edge(EdgeId(2)).is_some());
        assert_eq!(db.find_nodes_with_label("Database").len(), 1);
        assert_eq!(
            db.find_nodes_by_property("name", &Value::String("AevDB".to_owned()))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(db.find_edges_by_type("CONNECTS").len(), 1);
        assert_eq!(
            db.traverse(NodeId(5), Direction::Outgoing, None, 1)
                .unwrap()
                .len(),
            2
        );
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn crash_writer_child_process() {
        let Ok(path) = std::env::var("AEVDB_CRASH_TEST_PATH") else {
            return;
        };
        let mut db = Database::open(path).unwrap();
        db.insert_node(
            NodeRecord::new(
                NodeId(900),
                vec!["CrashRecovery".to_owned()],
                Properties::new(),
            )
            .unwrap(),
        )
        .unwrap();
        // Simulate abrupt process termination: destructors do not run, so the
        // parent test must clean up the stale lock after this process exits.
        std::process::exit(0);
    }

    #[test]
    fn recovers_committed_data_after_process_termination() {
        let path = temp_wal();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("tests::crash_writer_child_process")
            .arg("--nocapture")
            .env("AEVDB_CRASH_TEST_PATH", &path)
            .status()
            .unwrap();
        assert!(status.success());

        let mut lock_name = path.as_os_str().to_os_string();
        lock_name.push(".lock");
        fs::remove_file(std::path::PathBuf::from(lock_name)).unwrap();

        let db = Database::open(&path).unwrap();
        assert_eq!(db.graph().node_count(), 1);
        assert!(db.graph().get_node(NodeId(900)).is_some());
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn checkpoint_compacts_wal_and_preserves_graph_and_indexes() {
        let path = temp_wal();
        let before_size;
        {
            let mut db = Database::open(&path).unwrap();
            db.create_property_index("name").unwrap();
            for id in 1..=20 {
                let mut properties = Properties::new();
                properties.insert("name".to_owned(), Value::String(format!("node-{id}")));
                db.insert_node(
                    NodeRecord::new(NodeId(id), vec!["Record".to_owned()], properties).unwrap(),
                )
                .unwrap();
            }
            before_size = fs::metadata(&path).unwrap().len();
            db.checkpoint().unwrap();
            assert!(fs::metadata(&path).unwrap().len() < before_size);
            let mut properties = Properties::new();
            properties.insert("name".to_owned(), Value::String("after".to_owned()));
            db.insert_node(
                NodeRecord::new(NodeId(21), vec!["Record".to_owned()], properties).unwrap(),
            )
            .unwrap();
        }

        {
            let log = LogStore::open(&path).unwrap();
            assert_eq!(log.records().len(), 2);
            assert_eq!(log.records()[0].sequence, 1);
            assert_eq!(log.records()[1].sequence, 2);
        }

        let db = Database::open(&path).unwrap();
        assert_eq!(db.graph().node_count(), 21);
        assert_eq!(
            db.graph()
                .find_nodes_by_property("name", &Value::String("node-7".to_owned()))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            db.graph()
                .find_nodes_by_property("name", &Value::String("after".to_owned()))
                .unwrap()
                .len(),
            1
        );
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn property_index_definition_survives_reopen_and_batch_replay() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            db.create_property_index("name").unwrap();
            let node = NodeRecord::new(
                NodeId(77),
                Vec::<String>::new(),
                Properties::from([("name".to_owned(), Value::String("AevDB".to_owned()))]),
            )
            .unwrap();
            db.write_batch(|graph| {
                graph.insert_node(node)?;
                Ok(())
            })
            .unwrap();
        }
        let db = Database::open(&path).unwrap();
        assert_eq!(
            db.graph()
                .find_nodes_by_property("name", &Value::String("AevDB".to_owned()))
                .unwrap()
                .len(),
            1
        );
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn backup_refuses_a_locked_destination() {
        let path = temp_wal();
        let backup = path.with_file_name("locked-backup.wal");
        let mut lock_name = backup.as_os_str().to_os_string();
        lock_name.push(".lock");
        let lock_path = std::path::PathBuf::from(lock_name);
        fs::write(&lock_path, b"pid=0").unwrap();

        let mut db = Database::open(&path).unwrap();
        assert!(matches!(
            db.backup_to(&backup),
            Err(DatabaseError::BackupDestinationLocked(_))
        ));
        assert!(!backup.exists());
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn backup_can_be_opened_as_a_restored_database() {
        let path = temp_wal();
        let backup = path.with_file_name("backup.wal");
        {
            let mut db = Database::open(&path).unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(42), vec!["Backup".to_owned()], Properties::new()).unwrap(),
            )
            .unwrap();
            db.backup_to(&backup).unwrap();
        }
        let restored = Database::open(&backup).unwrap();
        assert_eq!(restored.graph().node_count(), 1);
        assert_eq!(
            restored.graph().get_node(NodeId(42)).unwrap().labels(),
            &["Backup".to_owned()]
        );
        drop(restored);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn write_batch_replays_deletes_replacements_and_index_changes() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            let mut first_properties = Properties::new();
            first_properties.insert("name".to_owned(), Value::String("before".to_owned()));
            db.insert_node(
                NodeRecord::new(NodeId(1), vec!["Old".to_owned()], first_properties).unwrap(),
            )
            .unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(2), Vec::<String>::new(), Properties::new()).unwrap(),
            )
            .unwrap();
            db.insert_edge(
                EdgeRecord::new(
                    EdgeId(1),
                    NodeId(1),
                    NodeId(2),
                    "OLD_LINK",
                    Properties::new(),
                )
                .unwrap(),
            )
            .unwrap();
            db.create_property_index("name").unwrap();

            db.write_batch(|graph| {
                graph.remove_node(NodeId(1))?;
                let mut replacement_properties = Properties::new();
                replacement_properties.insert("tag".to_owned(), Value::String("new".to_owned()));
                graph.insert_node(
                    NodeRecord::new(NodeId(1), vec!["New".to_owned()], replacement_properties)
                        .unwrap(),
                )?;
                graph.drop_property_index("name")?;
                graph.create_property_index("tag")?;
                graph.insert_edge(
                    EdgeRecord::new(
                        EdgeId(1),
                        NodeId(1),
                        NodeId(2),
                        "NEW_LINK",
                        Properties::new(),
                    )
                    .unwrap(),
                )?;
                Ok(())
            })
            .unwrap();
        }

        let db = Database::open(&path).unwrap();
        assert!(db.find_nodes_with_label("Old").is_empty());
        assert_eq!(db.find_nodes_with_label("New").len(), 1);
        assert!(db.find_edges_by_type("OLD_LINK").is_empty());
        assert_eq!(db.find_edges_by_type("NEW_LINK").len(), 1);
        assert!(
            db.find_nodes_by_property("name", &Value::String("before".to_owned()))
                .is_err()
        );
        assert_eq!(
            db.find_nodes_by_property("tag", &Value::String("new".to_owned()))
                .unwrap()
                .len(),
            1
        );
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn write_batch_is_atomic_and_persists_as_one_record() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            db.write_batch(|graph| {
                graph.insert_node(
                    NodeRecord::new(NodeId(1), Vec::<String>::new(), Properties::new()).unwrap(),
                )?;
                graph.insert_node(
                    NodeRecord::new(NodeId(2), Vec::<String>::new(), Properties::new()).unwrap(),
                )?;
                graph.insert_edge(
                    EdgeRecord::new(EdgeId(1), NodeId(1), NodeId(2), "LINKS", Properties::new())
                        .unwrap(),
                )?;
                Ok(())
            })
            .unwrap();
            assert_eq!(db.graph().node_count(), 2);
            assert_eq!(db.graph().edge_count(), 1);
        }
        let db = Database::open(&path).unwrap();
        assert_eq!(db.graph().node_count(), 2);
        assert_eq!(db.graph().edge_count(), 1);
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn failed_write_batch_does_not_commit_partial_changes() {
        let path = temp_wal();
        let mut db = Database::open(&path).unwrap();
        let result = db.write_batch(|graph| {
            graph.insert_node(
                NodeRecord::new(NodeId(1), Vec::<String>::new(), Properties::new()).unwrap(),
            )?;
            graph.insert_edge(
                EdgeRecord::new(
                    EdgeId(1),
                    NodeId(1),
                    NodeId(99),
                    "INVALID",
                    Properties::new(),
                )
                .unwrap(),
            )?;
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(db.graph().node_count(), 0);
        assert_eq!(db.graph().edge_count(), 0);
        assert!(db.log.records().is_empty());
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn replacement_operations_persist_across_reopen() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(1), vec!["OldLabel".to_owned()], Properties::new()).unwrap(),
            )
            .unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(2), vec!["Other".to_owned()], Properties::new()).unwrap(),
            )
            .unwrap();
            db.insert_edge(
                EdgeRecord::new(EdgeId(1), NodeId(1), NodeId(2), "OLD", Properties::new()).unwrap(),
            )
            .unwrap();

            db.replace_node(
                NodeRecord::new(NodeId(1), vec!["NewLabel".to_owned()], Properties::new()).unwrap(),
            )
            .unwrap();
            db.replace_edge(
                EdgeRecord::new(EdgeId(1), NodeId(2), NodeId(1), "NEW", Properties::new()).unwrap(),
            )
            .unwrap();
        }
        let db = Database::open(&path).unwrap();
        assert_eq!(db.graph().nodes_with_label("NewLabel").len(), 1);
        assert!(db.graph().nodes_with_label("OldLabel").is_empty());
        assert_eq!(db.graph().edges_of_type("NEW").len(), 1);
        assert!(db.graph().edges_of_type("OLD").is_empty());
        assert_eq!(db.graph().get_edge(EdgeId(1)).unwrap().source(), NodeId(2));
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn invalid_mutation_is_not_written_to_wal() {
        let path = temp_wal();
        let mut db = Database::open(&path).unwrap();
        let missing_edge = EdgeRecord::new(
            EdgeId(1),
            NodeId(10),
            NodeId(20),
            "MISSING",
            Properties::new(),
        )
        .unwrap();
        assert!(db.insert_edge(missing_edge).is_err());
        assert_eq!(db.graph().edge_count(), 0);
        assert!(db.log.records().is_empty());
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn deleting_node_persists_cascade() {
        let path = temp_wal();
        {
            let mut db = Database::open(&path).unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(1), Vec::<String>::new(), Properties::new()).unwrap(),
            )
            .unwrap();
            db.insert_node(
                NodeRecord::new(NodeId(2), Vec::<String>::new(), Properties::new()).unwrap(),
            )
            .unwrap();
            db.insert_edge(
                EdgeRecord::new(EdgeId(1), NodeId(1), NodeId(2), "R", Properties::new()).unwrap(),
            )
            .unwrap();
            db.remove_node(NodeId(1)).unwrap();
        }
        let db = Database::open(&path).unwrap();
        assert_eq!(db.graph().node_count(), 1);
        assert_eq!(db.graph().edge_count(), 0);
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn database_config_rejects_invalid_limits_before_creating_files() {
        let path = temp_wal();
        let config = DatabaseConfig {
            max_traversal_depth: 0,
            ..DatabaseConfig::default()
        };
        assert!(matches!(
            Database::open_with_config(&path, config),
            Err(DatabaseError::InvalidConfig(_))
        ));
        assert!(!path.exists());
        assert!(!path.with_extension("wal.lock").exists());
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn configured_traversal_depth_is_enforced() {
        let path = temp_wal();
        let config = DatabaseConfig {
            max_traversal_depth: 1,
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&path, config).unwrap();
        for id in 1..=3 {
            db.insert_node(
                NodeRecord::new(NodeId(id), Vec::<String>::new(), Properties::new()).unwrap(),
            )
            .unwrap();
        }
        db.insert_edge(
            EdgeRecord::new(EdgeId(1), NodeId(1), NodeId(2), "LINKS", Properties::new()).unwrap(),
        )
        .unwrap();
        db.insert_edge(
            EdgeRecord::new(EdgeId(2), NodeId(2), NodeId(3), "LINKS", Properties::new()).unwrap(),
        )
        .unwrap();
        assert!(db.traverse(NodeId(1), Direction::Outgoing, None, 2).is_err());
        assert_eq!(
            db.traverse(NodeId(1), Direction::Outgoing, None, 1)
                .unwrap()
                .len(),
            2
        );
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn configured_batch_operation_limit_rejects_oversized_batch() {
        let path = temp_wal();
        let config = DatabaseConfig {
            max_batch_operations: 1,
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&path, config).unwrap();
        let result = db.write_batch(|graph| {
            graph.insert_node(
                NodeRecord::new(NodeId(1), Vec::<String>::new(), Properties::new()).unwrap(),
            )?;
            graph.insert_node(
                NodeRecord::new(NodeId(2), Vec::<String>::new(), Properties::new()).unwrap(),
            )?;
            Ok(())
        });
        assert!(matches!(result, Err(DatabaseError::InvalidConfig(_))));
        assert_eq!(db.node_count(), 0);
        assert!(db.log.records().is_empty());
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }


    #[test]
    fn structured_listener_receives_commit_and_checkpoint_events() {
        use std::sync::{Arc, Mutex};
        let path = temp_wal();
        let events = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&events);
        let mut db = Database::open(&path).unwrap();
        db.set_event_listener(Arc::new(move |event| {
            captured.lock().unwrap().push(event.clone());
        }));
        db.insert_node(
            NodeRecord::new(NodeId(7), vec!["Observed".to_owned()], Properties::new()).unwrap(),
        )
        .unwrap();
        db.checkpoint().unwrap();
        let stats = db.stats().unwrap();
        assert_eq!(stats.committed_wal_records, 1);
        assert_eq!(stats.checkpoint_count, 1);
        assert_eq!(stats.recovered_wal_records, 0);
        let captured = events.lock().unwrap();
        assert!(matches!(captured[0], DatabaseEvent::MutationCommitted { sequence: 1, .. }));
        assert!(matches!(captured[1], DatabaseEvent::CheckpointCompleted { .. }));
        drop(captured);
        drop(db);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn listener_panics_do_not_interrupt_committed_database_operations() {
        let path = temp_wal();
        let mut db = Database::open(&path).unwrap();
        db.set_event_listener(Arc::new(|_| panic!("observer failure")));
        db.insert_node(
            NodeRecord::new(NodeId(8), Vec::<String>::new(), Properties::new()).unwrap(),
        )
        .unwrap();
        assert_eq!(db.node_count(), 1);
        drop(db);
        let reopened = Database::open(&path).unwrap();
        assert_eq!(reopened.node_count(), 1);
        drop(reopened);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

}
