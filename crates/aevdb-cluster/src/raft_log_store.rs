//! OpenRaft 0.10.2 durable log storage adapter.
use aevdb_storage::LogStore;
use openraft::alias::{LogIdOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::RaftTypeConfig;
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Serialize, Deserialize)]
enum JournalRecord {
    Append(Vec<Vec<u8>>),
    TruncateAfter(Option<u64>),
    Purge { index: u64, log_id: Vec<u8> },
    SaveVote(Vec<u8>),
    SaveCommitted(Option<Vec<u8>>),
}

struct Inner<C: RaftTypeConfig> {
    wal: LogStore,
    entries: BTreeMap<u64, C::Entry>,
    last_purged: Option<LogIdOf<C>>,
    vote: Option<VoteOf<C>>,
    committed: Option<LogIdOf<C>>,
}

impl<C> Inner<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone + Serialize + DeserializeOwned,
{
    fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut wal = LogStore::open(path).map_err(io::Error::other)?;
        let recovered = wal.take_recovered_records();
        let mut this = Self {
            wal,
            entries: BTreeMap::new(),
            last_purged: None,
            vote: None,
            committed: None,
        };
        for item in recovered {
            let record: JournalRecord = serde_json::from_slice(&item.payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            this.replay(record)?;
        }
        Ok(this)
    }

    fn persist(&mut self, record: JournalRecord) -> io::Result<()> {
        self.validate_record(&record)?;
        let bytes = serde_json::to_vec(&record).map_err(io::Error::other)?;
        self.wal.append(&bytes).map_err(io::Error::other)?;
        self.replay(record)
    }

    /// Validate all invariants before the record becomes durable. A rejected
    /// operation must never poison the recovery stream with an invalid record.
    fn validate_record(&self, record: &JournalRecord) -> io::Result<()> {
        match record {
            JournalRecord::Append(items) => {
                let mut previous = self.entries.keys().next_back().copied()
                    .or_else(|| self.last_purged.as_ref().map(|id| id.index()));
                for bytes in items {
                    let entry: C::Entry = serde_json::from_slice(bytes)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    let index = entry.index();
                    let expected = previous.map_or(0, |p| p.saturating_add(1));
                    if index != expected {
                        return Err(io::Error::new(io::ErrorKind::InvalidInput, "Raft log append would create an index gap or overwrite an existing entry"));
                    }
                    previous = Some(index);
                }
            }
            JournalRecord::TruncateAfter(last) => {
                let first_removed = last.map_or(0, |index| index.saturating_add(1));
                if self.committed.as_ref().is_some_and(|id| id.index() >= first_removed) {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot truncate a committed Raft entry"));
                }
            }
            JournalRecord::Purge { index, log_id } => {
                let id: LogIdOf<C> = serde_json::from_slice(log_id)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let last_available = self.entries.keys().next_back().copied()
                    .or_else(|| self.last_purged.as_ref().map(|old| old.index()));
                if id.index() != *index {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "purge index does not match its log ID"));
                }
                if let Some(previous) = self.last_purged.as_ref() {
                    if *index < previous.index() {
                        return Ok(());
                    }
                    if *index == previous.index() {
                        if id == *previous {
                            return Ok(());
                        }
                        return Err(io::Error::new(io::ErrorKind::InvalidInput, "conflicting purge log ID at an already purged index"));
                    }
                }
                if last_available.is_none_or(|last| *index > last) {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "purge marker is beyond the available Raft log"));
                }
                if self.committed.as_ref().is_none_or(|committed| committed.index() < *index) {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot purge beyond the committed log"));
                }
            }
            JournalRecord::SaveVote(bytes) => {
                let _: VoteOf<C> = serde_json::from_slice(bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            }
            JournalRecord::SaveCommitted(bytes) => {
                let next: Option<LogIdOf<C>> = bytes.as_ref()
                    .map(|bytes| serde_json::from_slice(bytes))
                    .transpose()
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                if match (&self.committed, &next) {
                    (Some(current), Some(candidate)) => candidate.index() < current.index(),
                    (Some(_), None) => true,
                    _ => false,
                } {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "committed Raft index cannot move backwards"));
                }
            }
        }
        Ok(())
    }

    fn replay(&mut self, record: JournalRecord) -> io::Result<()> {
        match record {
            JournalRecord::Append(items) => {
                let mut previous = self.entries.keys().next_back().copied()
                    .or_else(|| self.last_purged.as_ref().map(|id| id.index()));
                for bytes in items {
                    let entry: C::Entry = serde_json::from_slice(&bytes)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    let index = entry.index();
                    let expected = previous.map_or(0, |p| p.saturating_add(1));
                    if index != expected {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "Raft log contains an index gap"));
                    }
                    self.entries.insert(index, entry);
                    previous = Some(index);
                }
            }
            JournalRecord::TruncateAfter(last) => {
                let first_removed = last.map_or(0, |index| index.saturating_add(1));
                if self.committed.as_ref().is_some_and(|id| id.index() >= first_removed) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "attempted to truncate a committed Raft entry"));
                }
                self.entries.split_off(&first_removed);
            }
            JournalRecord::Purge { index, log_id } => {
                let id: LogIdOf<C> = serde_json::from_slice(&log_id)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                if id.index() != index {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "purge index does not match its log ID"));
                }
                if let Some(previous) = self.last_purged.as_ref() {
                    if index < previous.index() {
                        return Ok(());
                    }
                    if index == previous.index() {
                        if id == *previous {
                            return Ok(());
                        }
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "conflicting purge log ID at an already purged index"));
                    }
                }
                let last_available = self.entries.keys().next_back().copied()
                    .or_else(|| self.last_purged.as_ref().map(|old| old.index()));
                if last_available.is_none_or(|last| index > last) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "purge marker is beyond the available Raft log"));
                }
                if self.committed.as_ref().is_none_or(|committed| committed.index() < index) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "cannot purge beyond the committed log"));
                }
                self.entries.retain(|entry_index, _| *entry_index > index);
                self.last_purged = Some(id);
            }
            JournalRecord::SaveVote(bytes) => {
                let vote: VoteOf<C> = serde_json::from_slice(&bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                self.vote = Some(vote);
            }
            JournalRecord::SaveCommitted(bytes) => {
                self.committed = bytes.map(|v| serde_json::from_slice(&v))
                    .transpose().map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            }
        }
        Ok(())
    }
}

/// Cloneable, single-writer durable OpenRaft log store.
#[derive(Clone)]
pub struct OpenRaftLogStore<C: RaftTypeConfig> {
    inner: Arc<Mutex<Inner<C>>>,
}

impl<C> OpenRaftLogStore<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone + Serialize + DeserializeOwned,
{
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self { inner: Arc::new(Mutex::new(Inner::open(path)?)) })
    }

    fn lock(&self) -> io::Result<std::sync::MutexGuard<'_, Inner<C>>> {
        self.inner.lock().map_err(|_| io::Error::other("Raft log mutex poisoned"))
    }
}

impl<C> RaftLogReader<C> for OpenRaftLogStore<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone + Serialize + DeserializeOwned,
    C::NodeId: Send + Sync,
{
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<C::Entry>>
    where
        RB: RangeBounds<u64> + Clone + Debug + Send,
    {
        let inner = self.lock()?;
        Ok(inner.entries.range(range).map(|(_, entry)| entry.clone()).collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        Ok(self.lock()?.vote.clone())
    }
}

impl<C> RaftLogStorage<C> for OpenRaftLogStore<C>
where
    C: RaftTypeConfig,
    C::Entry: Clone + Serialize + DeserializeOwned,
    C::NodeId: Send + Sync,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let inner = self.lock()?;
        let last_log_id = inner.entries.values().next_back().map(RaftEntry::log_id)
            .or_else(|| inner.last_purged.clone());
        Ok(LogState { last_purged_log_id: inner.last_purged.clone(), last_log_id })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader { self.clone() }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        let bytes = serde_json::to_vec(vote).map_err(io::Error::other)?;
        self.lock()?.persist(JournalRecord::SaveVote(bytes))
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> io::Result<()> {
        let bytes = committed.as_ref().map(serde_json::to_vec).transpose().map_err(io::Error::other)?;
        self.lock()?.persist(JournalRecord::SaveCommitted(bytes))
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<C>>> {
        Ok(self.lock()?.committed.clone())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = C::Entry> + Send,
        I::IntoIter: Send,
    {
        let encoded = entries.into_iter().map(|entry| serde_json::to_vec(&entry).map_err(io::Error::other))
            .collect::<io::Result<Vec<_>>>()?;
        let result = self.lock()?.persist(JournalRecord::Append(encoded));
        callback.io_completed(result.as_ref().map(|_| ()).map_err(|e| io::Error::new(e.kind(), e.to_string())));
        result
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> io::Result<()> {
        self.lock()?.persist(JournalRecord::TruncateAfter(last_log_id.map(|id| id.index())))
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> io::Result<()> {
        let index = log_id.index();
        let bytes = serde_json::to_vec(&log_id).map_err(io::Error::other)?;
        self.lock()?.persist(JournalRecord::Purge { index, log_id: bytes })
    }
}
