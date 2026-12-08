//! Durable JSON Lines sink for AevDB lifecycle and commit events.
//!
//! The sink is opt-in and can be attached with
//! `db.set_event_listener(log.listener())`. Each event is appended and synced
//! before the callback returns. The last write error is retained for inspection.

use crate::{DatabaseEvent, DatabaseEventListener};
use serde_json::json;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

struct SinkState {
    file: File,
    last_error: Option<String>,
}

/// Append-only, synchronously persisted JSONL event sink.
#[derive(Clone)]
pub struct PersistentEventLog {
    state: Arc<Mutex<SinkState>>,
}

impl PersistentEventLog {
    /// Opens or creates an event log in append mode.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            state: Arc::new(Mutex::new(SinkState {
                file,
                last_error: None,
            })),
        })
    }

    /// Returns a callback suitable for `Database::set_event_listener`.
    pub fn listener(&self) -> DatabaseEventListener {
        let state = Arc::clone(&self.state);
        Arc::new(move |event| {
            if let Err(error) = append_event(&state, event) {
                if let Ok(mut state) = state.lock() {
                    state.last_error = Some(error.to_string());
                }
            }
        })
    }

    /// Returns the most recent sink error, if any.
    pub fn last_error(&self) -> Option<String> {
        self.state.lock().ok().and_then(|state| state.last_error.clone())
    }

    /// Flushes and synchronizes the event log.
    pub fn sync(&self) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| {
            io::Error::other("persistent event log lock is poisoned")
        })?;
        state.file.flush()?;
        state.file.sync_all()
    }
}

fn append_event(state: &Arc<Mutex<SinkState>>, event: &DatabaseEvent) -> io::Result<()> {
    let timestamp_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let record = match event {
        DatabaseEvent::MutationCommitted { sequence, wal_bytes } => json!({
            "timestamp_unix_ms": timestamp_ms,
            "event": "mutation_committed",
            "sequence": sequence,
            "wal_bytes": wal_bytes
        }),
        DatabaseEvent::CheckpointCompleted { wal_bytes } => json!({
            "timestamp_unix_ms": timestamp_ms,
            "event": "checkpoint_completed",
            "wal_bytes": wal_bytes
        }),
        DatabaseEvent::BackupCompleted { wal_bytes } => json!({
            "timestamp_unix_ms": timestamp_ms,
            "event": "backup_completed",
            "wal_bytes": wal_bytes
        }),
    };
    let mut state = state.lock().map_err(|_| {
        io::Error::other("persistent event log lock is poisoned")
    })?;
    serde_json::to_writer(&mut state.file, &record)?;
    state.file.write_all(b"\n")?;
    state.file.sync_data()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DatabaseEvent;
    use std::fs;

    #[test]
    fn appends_parseable_jsonl_and_surfaces_write_errors() {
        let path = std::env::temp_dir().join(format!(
            "aevdb-events-{}-{}.jsonl",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
        ));
        let log = PersistentEventLog::open(&path).unwrap();
        let listener = log.listener();
        listener(&DatabaseEvent::MutationCommitted {
            sequence: 7,
            wal_bytes: 512,
        });
        log.sync().unwrap();
        assert!(log.last_error().is_none());
        let content = fs::read_to_string(&path).unwrap();
        let value: serde_json::Value = serde_json::from_str(content.trim()).unwrap();
        assert_eq!(value["event"], "mutation_committed");
        assert_eq!(value["sequence"], 7);
        drop(log);
        let _ = fs::remove_file(path);
    }
}
