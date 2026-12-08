//! Immutable, checksummed cluster snapshot files.
//! Snapshots are stored separately from the append-only Raft command journal.

use crate::ClusterMember;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 8] = b"AEVSNAP1";
const HEADER_BYTES: usize = 48;
const MAX_SNAPSHOT_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub membership: Vec<ClusterMember>,
    pub state: Vec<u8>,
}

impl ClusterSnapshot {
    pub fn validate(&self) -> io::Result<()> {
        if self.last_included_index == 0 || self.last_included_term == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "snapshot log index and term must be non-zero"));
        }
        if self.state.is_empty() || self.state.len() > MAX_SNAPSHOT_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "snapshot state size is outside the supported range"));
        }
        let mut ids = std::collections::BTreeSet::new();
        for member in &self.membership {
            if member.id == 0 || member.raft_address.trim().is_empty() || !ids.insert(member.id) {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "snapshot membership contains an invalid or duplicate member"));
            }
        }
        Ok(())
    }
}

/// Immutable snapshot directory. The latest snapshot is selected by included log index.
#[derive(Clone, Debug)]
pub struct SnapshotStore {
    directory: PathBuf,
}

impl SnapshotStore {
    pub fn new(directory: impl AsRef<Path>) -> Self {
        Self { directory: directory.as_ref().to_path_buf() }
    }

    pub fn save(&self, snapshot: &ClusterSnapshot) -> io::Result<PathBuf> {
        snapshot.validate()?;
        fs::create_dir_all(&self.directory)?;
        let destination = self.directory.join(format!(
            "snapshot-{:020}-{:020}.aevsnap",
            snapshot.last_included_index, snapshot.last_included_term
        ));
        let payload = serde_json::to_vec(snapshot)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if payload.len() > MAX_SNAPSHOT_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "encoded snapshot exceeds maximum size"));
        }
        if destination.exists() {
            let existing = read_snapshot_file(&destination)?;
            if existing == *snapshot { return Ok(destination); }
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "snapshot index and term already exist with different content"));
        }

        let temp = self.directory.join(format!(
            ".snapshot-{}-{}.tmp",
            std::process::id(),
            snapshot.last_included_index
        ));
        let digest = Sha256::digest(&payload);
        let result = (|| {
            let mut file = OpenOptions::new().write(true).create_new(true).open(&temp)?;
            file.write_all(MAGIC)?;
            file.write_all(&(payload.len() as u64).to_le_bytes())?;
            file.write_all(&digest)?;
            file.write_all(&payload)?;
            file.sync_all()?;
            fs::rename(&temp, &destination)?;
            sync_directory(&self.directory)?;
            Ok::<(), io::Error>(())
        })();
        if result.is_err() { let _ = fs::remove_file(&temp); }
        result?;
        Ok(destination)
    }

    pub fn latest(&self) -> io::Result<Option<ClusterSnapshot>> {
        if !self.directory.exists() { return Ok(None); }
        let mut paths = Vec::new();
        for item in fs::read_dir(&self.directory)? {
            let path = item?.path();
            if path.extension().is_some_and(|ext| ext == "aevsnap") { paths.push(path); }
        }
        paths.sort();
        match paths.pop() {
            Some(path) => read_snapshot_file(&path).map(Some),
            None => Ok(None),
        }
    }

    pub fn load(&self, path: impl AsRef<Path>) -> io::Result<ClusterSnapshot> {
        read_snapshot_file(path.as_ref())
    }
}

fn read_snapshot_file(path: &Path) -> io::Result<ClusterSnapshot> {
    let mut file = File::open(path)?;
    let mut header = [0u8; HEADER_BYTES];
    file.read_exact(&mut header)?;
    if &header[..8] != MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid AevDB snapshot magic"));
    }
    let length = u64::from_le_bytes(header[8..16].try_into().unwrap()) as usize;
    if length == 0 || length > MAX_SNAPSHOT_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid AevDB snapshot length"));
    }
    let mut payload = vec![0u8; length];
    file.read_exact(&mut payload)?;
    let mut trailing = [0u8; 1];
    if file.read(&mut trailing)? != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing bytes after snapshot payload"));
    }
    let digest = Sha256::digest(&payload);
    if header[16..48] != digest[..] {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "AevDB snapshot checksum mismatch"));
    }
    let snapshot: ClusterSnapshot = serde_json::from_slice(&payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    snapshot.validate()?;
    Ok(snapshot)
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    { File::open(path)?.sync_all()?; }
    #[cfg(not(unix))]
    { let _ = path; }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn directory() -> PathBuf {
        std::env::temp_dir().join(format!("aevdb-snapshots-{}-{}",
            std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()))
    }
    fn sample(index: u64) -> ClusterSnapshot {
        ClusterSnapshot {
            last_included_index: index,
            last_included_term: 2,
            membership: vec![
                ClusterMember { id: 1, raft_address: "127.0.0.1:9101".to_owned() },
                ClusterMember { id: 2, raft_address: "127.0.0.1:9102".to_owned() },
                ClusterMember { id: 3, raft_address: "127.0.0.1:9103".to_owned() },
            ],
            state: vec![index as u8; 1024],
        }
    }

    #[test]
    fn saves_and_loads_latest_snapshot_with_checksum() {
        let dir = directory();
        let store = SnapshotStore::new(&dir);
        store.save(&sample(10)).unwrap();
        store.save(&sample(20)).unwrap();
        assert_eq!(store.latest().unwrap(), Some(sample(20)));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_snapshot_corruption() {
        let dir = directory();
        let store = SnapshotStore::new(&dir);
        let path = store.save(&sample(10)).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        assert_eq!(store.load(path).unwrap_err().kind(), io::ErrorKind::InvalidData);
        let _ = fs::remove_dir_all(dir);
    }
}
