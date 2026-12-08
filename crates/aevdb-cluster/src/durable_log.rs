//! Append-only durable journal for Raft entries and consensus metadata.
//! This is a persistence primitive, not yet an OpenRaft storage-trait adapter.

use crate::ReplicatedCommand;
use aevdb_storage::{LogStore, StorageError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRaftEntry {
    pub index: u64,
    pub term: u64,
    pub command: ReplicatedCommand,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredVote {
    pub term: u64,
    pub candidate_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum JournalRecord {
    Append(Vec<StoredRaftEntry>),
    TruncateFrom(u64),
    PurgeThrough(u64),
    SaveVote(StoredVote),
    SaveCommitted(Option<u64>),
}

#[derive(Debug)]
pub enum DurableLogError {
    Storage(StorageError),
    Codec(String),
    Invalid(String),
    IndexGap { expected: u64, actual: u64 },
    CommittedTruncation { requested: u64, committed: u64 },
    UncommittedPurge { requested: u64, committed: u64 },
    VoteRegression { current: u64, requested: u64 },
    CommitRegression { current: u64, requested: u64 },
    CommitBeyondLog { requested: u64, last: u64 },
}
impl fmt::Display for DurableLogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "{e}"),
            Self::Codec(e) => write!(f, "Raft journal codec error: {e}"),
            Self::Invalid(e) => write!(f, "invalid Raft journal operation: {e}"),
            Self::IndexGap { expected, actual } => write!(f, "expected Raft index {expected}, got {actual}"),
            Self::CommittedTruncation { requested, committed } => write!(f, "cannot truncate committed index {requested} (committed={committed})"),
            Self::UncommittedPurge { requested, committed } => write!(f, "cannot purge uncommitted index {requested} (committed={committed})"),
            Self::VoteRegression { current, requested } => write!(f, "vote term regressed from {current} to {requested}"),
            Self::CommitRegression { current, requested } => write!(f, "commit index regressed from {current} to {requested}"),
            Self::CommitBeyondLog { requested, last } => write!(f, "commit index {requested} exceeds last log index {last}"),
        }
    }
}
impl std::error::Error for DurableLogError {}
impl From<StorageError> for DurableLogError { fn from(e: StorageError) -> Self { Self::Storage(e) } }

/// Single-writer durable Raft journal. Each logical mutation is itself a WAL record.
pub struct DurableConsensusLog {
    store: LogStore,
    entries: BTreeMap<u64, StoredRaftEntry>,
    purged_through: Option<u64>,
    vote: Option<StoredVote>,
    committed_index: Option<u64>,
}

impl DurableConsensusLog {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DurableLogError> {
        let store = LogStore::open(path)?;
        let mut this = Self { store, entries: BTreeMap::new(), purged_through: None, vote: None, committed_index: None };
        let records: Vec<Vec<u8>> = this.store.records().iter().map(|r| r.payload.clone()).collect();
        for bytes in records {
            let record: JournalRecord = serde_json::from_slice(&bytes).map_err(|e| DurableLogError::Codec(e.to_string()))?;
            this.apply_record(record)?;
        }
        Ok(this)
    }

    pub fn append(&mut self, entries: Vec<StoredRaftEntry>) -> Result<(), DurableLogError> {
        if entries.is_empty() { return Ok(()); }
        let first = self.last_log_index().map_or(1, |v| v + 1);
        for (offset, entry) in entries.iter().enumerate() {
            let expected = first + offset as u64;
            if entry.index != expected { return Err(DurableLogError::IndexGap { expected, actual: entry.index }); }
            if entry.term == 0 { return Err(DurableLogError::Invalid("entry term must be non-zero".into())); }
            entry.command.validate().map_err(|e| DurableLogError::Invalid(e.to_string()))?;
        }
        self.persist(JournalRecord::Append(entries))
    }

    pub fn truncate_from(&mut self, index: u64) -> Result<(), DurableLogError> {
        if let Some(committed) = self.committed_index.filter(|v| index <= *v) {
            return Err(DurableLogError::CommittedTruncation { requested: index, committed });
        }
        if self.purged_through.is_some_and(|v| index <= v) {
            return Err(DurableLogError::Invalid("cannot truncate already-purged entries".into()));
        }
        self.persist(JournalRecord::TruncateFrom(index))
    }

    pub fn purge_through(&mut self, index: u64) -> Result<(), DurableLogError> {
        let committed = self.committed_index.unwrap_or(0);
        if index > committed { return Err(DurableLogError::UncommittedPurge { requested: index, committed }); }
        if self.purged_through.is_some_and(|v| index <= v) { return Ok(()); }
        self.persist(JournalRecord::PurgeThrough(index))
    }

    pub fn save_vote(&mut self, vote: StoredVote) -> Result<(), DurableLogError> {
        if vote.term == 0 || vote.candidate_id == 0 { return Err(DurableLogError::Invalid("vote term and candidate ID must be non-zero".into())); }
        if let Some(current) = &self.vote {
            if vote.term < current.term { return Err(DurableLogError::VoteRegression { current: current.term, requested: vote.term }); }
        }
        self.persist(JournalRecord::SaveVote(vote))
    }

    pub fn save_committed(&mut self, index: Option<u64>) -> Result<(), DurableLogError> {
        if let Some(requested) = index {
            let current = self.committed_index.unwrap_or(0);
            if requested < current { return Err(DurableLogError::CommitRegression { current, requested }); }
            let last = self.last_log_index().unwrap_or(self.purged_through.unwrap_or(0));
            if requested > last { return Err(DurableLogError::CommitBeyondLog { requested, last }); }
        }
        self.persist(JournalRecord::SaveCommitted(index))
    }

    pub fn get(&self, index: u64) -> Option<&StoredRaftEntry> { self.entries.get(&index) }
    pub fn entries(&self, start: u64, end_exclusive: u64) -> Vec<StoredRaftEntry> {
        self.entries.range(start..end_exclusive).map(|(_, e)| e.clone()).collect()
    }
    pub fn last_log_index(&self) -> Option<u64> { self.entries.keys().next_back().copied().or(self.purged_through) }
    pub fn purged_through(&self) -> Option<u64> { self.purged_through }
    pub fn vote(&self) -> Option<&StoredVote> { self.vote.as_ref() }
    pub fn committed_index(&self) -> Option<u64> { self.committed_index }
    pub fn sync(&mut self) -> Result<(), DurableLogError> { self.store.sync().map_err(Into::into) }

    fn persist(&mut self, record: JournalRecord) -> Result<(), DurableLogError> {
        let bytes = serde_json::to_vec(&record).map_err(|e| DurableLogError::Codec(e.to_string()))?;
        self.store.append(&bytes)?;
        self.apply_record(record)
    }

    fn apply_record(&mut self, record: JournalRecord) -> Result<(), DurableLogError> {
        match record {
            JournalRecord::Append(entries) => {
                let first = self.last_log_index().map_or(1, |v| v + 1);
                for (offset, entry) in entries.into_iter().enumerate() {
                    let expected = first + offset as u64;
                    if entry.index != expected { return Err(DurableLogError::IndexGap { expected, actual: entry.index }); }
                    self.entries.insert(entry.index, entry);
                }
            }
            JournalRecord::TruncateFrom(index) => { self.entries.split_off(&index); }
            JournalRecord::PurgeThrough(index) => {
                self.entries.retain(|entry_index, _| *entry_index > index);
                self.purged_through = Some(index);
            }
            JournalRecord::SaveVote(vote) => { self.vote = Some(vote); }
            JournalRecord::SaveCommitted(index) => { self.committed_index = index; }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!("aevdb-raft-log-{}-{}.wal", std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()))
    }
    fn entry(index: u64, term: u64) -> StoredRaftEntry {
        StoredRaftEntry { index, term, command: ReplicatedCommand {
            schema_version: ReplicatedCommand::CURRENT_SCHEMA_VERSION,
            request_id: [index as u8 + 1; 16], payload: vec![index as u8],
        }}
    }
    fn cleanup(path: &std::path::Path) {
        let _ = std::fs::remove_file(path);
        let mut lock = path.as_os_str().to_os_string(); lock.push(".lock");
        let _ = std::fs::remove_file(std::path::PathBuf::from(lock));
    }

    #[test]
    fn journal_recovers_entries_vote_commit_and_purge() {
        let path = temp_path();
        {
            let mut log = DurableConsensusLog::open(&path).unwrap();
            log.append(vec![entry(1, 1), entry(2, 1), entry(3, 2)]).unwrap();
            log.save_vote(StoredVote { term: 2, candidate_id: 3 }).unwrap();
            log.save_committed(Some(2)).unwrap();
            log.purge_through(1).unwrap();
            log.sync().unwrap();
        }
        let log = DurableConsensusLog::open(&path).unwrap();
        assert_eq!(log.purged_through(), Some(1));
        assert_eq!(log.committed_index(), Some(2));
        assert_eq!(log.vote(), Some(&StoredVote { term: 2, candidate_id: 3 }));
        assert!(log.get(1).is_none());
        assert_eq!(log.get(2).unwrap().term, 1);
        assert_eq!(log.get(3).unwrap().term, 2);
        drop(log); cleanup(&path);
    }

    #[test]
    fn journal_rejects_index_gaps_and_committed_truncation() {
        let path = temp_path();
        let mut log = DurableConsensusLog::open(&path).unwrap();
        assert!(matches!(log.append(vec![entry(2, 1)]), Err(DurableLogError::IndexGap { .. })));
        log.append(vec![entry(1, 1), entry(2, 1)]).unwrap();
        log.save_committed(Some(1)).unwrap();
        assert!(matches!(log.truncate_from(1), Err(DurableLogError::CommittedTruncation { .. })));
        drop(log); cleanup(&path);
    }
}
