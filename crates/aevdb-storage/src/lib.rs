//! Append-only write-ahead log for the embedded AevDB engine.
//!
//! The log is intentionally generic: graph serialization and transaction
//! semantics are layered above this crate. A successful append is synced
//! before it is acknowledged to the caller.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const FILE_MAGIC: &[u8; 8] = b"AEVDBWAL";
const FORMAT_VERSION: u32 = 1;
const HEADER_LEN: u64 = 12;
const RECORD_PREFIX_LEN: usize = 16;
const MAX_RECORD_SIZE: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub sequence: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    InvalidHeader,
    UnsupportedVersion(u32),
    CorruptRecord { offset: u64, reason: &'static str },
    RecordTooLarge(usize),
    SequenceExhausted,
    DatabaseLocked(PathBuf),
    Poisoned,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "storage I/O error: {error}"),
            Self::InvalidHeader => write!(f, "invalid AevDB WAL header"),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported AevDB WAL format version: {version}")
            }
            Self::CorruptRecord { offset, reason } => {
                write!(f, "corrupt WAL record at byte {offset}: {reason}")
            }
            Self::RecordTooLarge(size) => write!(f, "WAL record is too large: {size} bytes"),
            Self::SequenceExhausted => write!(f, "WAL sequence number exhausted"),
            Self::DatabaseLocked(path) => write!(f, "database is already open (lock file: {})", path.display()),
            Self::Poisoned => write!(f, "WAL is in an uncertain I/O state; close and reopen it"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}


struct FileLock {
    path: PathBuf,
    file: Option<File>,
}

impl FileLock {
    fn acquire(database_path: &Path) -> Result<Self, StorageError> {
        let mut lock_name = database_path.as_os_str().to_os_string();
        lock_name.push(".lock");
        let path = PathBuf::from(lock_name);
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                return Err(StorageError::DatabaseLocked(path));
            }
            Err(error) => return Err(StorageError::Io(error)),
        };
        if let Err(error) = writeln!(file, "pid={}", std::process::id()) {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(StorageError::Io(error));
        }
        if let Err(error) = file.sync_all() {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(StorageError::Io(error));
        }
        Ok(Self { path, file: Some(file) })
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        drop(self.file.take());
        let _ = fs::remove_file(&self.path);
    }
}

/// A single-writer append-only WAL.
///
/// Opening a WAL replays valid records. An incomplete final record is treated
/// as an interrupted append and truncated to the last complete record.
/// A complete record with an invalid checksum is reported as corruption.
pub struct LogStore {
    path: PathBuf,
    file: File,
    records: Vec<LogRecord>,
    next_sequence: u64,
    end_offset: u64,
    poisoned: bool,
    // Keep the lock as the final field so it is released after the WAL handle closes.
    _lock: FileLock,
}

impl LogStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }

        let lock = FileLock::acquire(&path)?;
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;

        let file_len = file.metadata()?.len();
        if file_len == 0 {
            file.write_all(FILE_MAGIC)?;
            file.write_all(&FORMAT_VERSION.to_le_bytes())?;
            file.sync_all()?;
        } else if file_len < HEADER_LEN {
            return Err(StorageError::InvalidHeader);
        }

        file.seek(SeekFrom::Start(0))?;
        let mut header = [0u8; HEADER_LEN as usize];
        file.read_exact(&mut header)?;
        if &header[..8] != FILE_MAGIC {
            return Err(StorageError::InvalidHeader);
        }
        let version = u32::from_le_bytes(header[8..12].try_into().expect("fixed header slice"));
        if version != FORMAT_VERSION {
            return Err(StorageError::UnsupportedVersion(version));
        }

        let (records, end_offset) = recover_records(&mut file)?;
        let next_sequence = records
            .last()
            .map_or(Ok(1), |record| record.sequence.checked_add(1).ok_or(StorageError::SequenceExhausted))?;

        file.seek(SeekFrom::Start(end_offset))?;
        Ok(Self {
            path,
            _lock: lock,
            file,
            records,
            next_sequence,
            end_offset,
            poisoned: false,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn records(&self) -> &[LogRecord] {
        &self.records
    }

    /// Transfers recovered records to the caller so the WAL does not retain
    /// a second in-memory copy after database replay.
    pub fn take_recovered_records(&mut self) -> Vec<LogRecord> {
        std::mem::take(&mut self.records)
    }

    pub fn append(&mut self, payload: &[u8]) -> Result<u64, StorageError> {
        if self.poisoned {
            return Err(StorageError::Poisoned);
        }
        if payload.len() > MAX_RECORD_SIZE {
            return Err(StorageError::RecordTooLarge(payload.len()));
        }
        let sequence = self.next_sequence;
        let next_sequence = sequence.checked_add(1).ok_or(StorageError::SequenceExhausted)?;
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| StorageError::RecordTooLarge(payload.len()))?;
        let checksum = checksum(sequence, payload);

        let write_result = (|| -> io::Result<()> {
            self.file.seek(SeekFrom::Start(self.end_offset))?;
            self.file.write_all(&payload_len.to_le_bytes())?;
            self.file.write_all(&sequence.to_le_bytes())?;
            self.file.write_all(&checksum.to_le_bytes())?;
            self.file.write_all(payload)?;
            self.file.sync_data()
        })();
        if let Err(error) = write_result {
            self.poisoned = true;
            return Err(StorageError::Io(error));
        }

        let record_size = RECORD_PREFIX_LEN as u64 + payload.len() as u64;
        self.end_offset += record_size;
        self.next_sequence = next_sequence;
        Ok(sequence)
    }

    pub fn sync(&mut self) -> Result<(), StorageError> {
        if self.poisoned {
            return Err(StorageError::Poisoned);
        }
        if let Err(error) = self.file.sync_all() {
            self.poisoned = true;
            return Err(StorageError::Io(error));
        }
        Ok(())
    }
}

fn recover_records(file: &mut File) -> Result<(Vec<LogRecord>, u64), StorageError> {
    let file_len = file.metadata()?.len();
    let mut offset = HEADER_LEN;
    let mut records = Vec::new();
    let mut expected_sequence = 1u64;

    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < RECORD_PREFIX_LEN as u64 {
            file.set_len(offset)?;
            file.sync_all()?;
            break;
        }

        file.seek(SeekFrom::Start(offset))?;
        let mut prefix = [0u8; RECORD_PREFIX_LEN];
        file.read_exact(&mut prefix)?;
        let payload_len = u32::from_le_bytes(prefix[0..4].try_into().expect("fixed prefix slice")) as usize;
        let sequence = u64::from_le_bytes(prefix[4..12].try_into().expect("fixed prefix slice"));
        let stored_checksum = u32::from_le_bytes(prefix[12..16].try_into().expect("fixed prefix slice"));

        if payload_len > MAX_RECORD_SIZE {
            return Err(StorageError::CorruptRecord {
                offset,
                reason: "declared payload exceeds the configured maximum",
            });
        }
        if sequence != expected_sequence {
            return Err(StorageError::CorruptRecord {
                offset,
                reason: "non-contiguous sequence number",
            });
        }

        let total_len = RECORD_PREFIX_LEN as u64 + payload_len as u64;
        if remaining < total_len {
            file.set_len(offset)?;
            file.sync_all()?;
            break;
        }

        let mut payload = vec![0u8; payload_len];
        file.read_exact(&mut payload)?;
        if checksum(sequence, &payload) != stored_checksum {
            return Err(StorageError::CorruptRecord {
                offset,
                reason: "checksum mismatch",
            });
        }

        records.push(LogRecord { sequence, payload });
        expected_sequence = expected_sequence
            .checked_add(1)
            .ok_or(StorageError::SequenceExhausted)?;
        offset += total_len;
    }

    Ok((records, offset))
}

/// CRC-32/ISO-HDLC. This detects accidental corruption; it is not a
/// cryptographic integrity or authenticity mechanism.
fn checksum(sequence: u64, payload: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in sequence.to_le_bytes().iter().chain(payload.iter()) {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            let mask = 0u32.wrapping_sub(crc & 1);
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos();
            let path = std::env::temp_dir().join(format!("aevdb-storage-{nonce}"));
            fs::create_dir_all(&path).expect("create test directory");
            Self(path)
        }

        fn file(&self) -> PathBuf {
            self.0.join("data.wal")
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn appends_and_recovers_records() {
        let dir = TestDir::new();
        {
            let mut log = LogStore::open(dir.file()).unwrap();
            assert_eq!(log.append(b"first").unwrap(), 1);
            assert_eq!(log.append(b"second").unwrap(), 2);
        }
        let log = LogStore::open(dir.file()).unwrap();
        assert_eq!(log.records(), &[
            LogRecord { sequence: 1, payload: b"first".to_vec() },
            LogRecord { sequence: 2, payload: b"second".to_vec() },
        ]);
    }

    #[test]
    fn truncates_incomplete_final_record() {
        let dir = TestDir::new();
        {
            let mut log = LogStore::open(dir.file()).unwrap();
            log.append(b"complete").unwrap();
        }
        let original_len = fs::metadata(dir.file()).unwrap().len();
        let mut file = OpenOptions::new().append(true).open(dir.file()).unwrap();
        file.write_all(&[10, 0, 0, 0, 3, 0]).unwrap();
        drop(file);

        let log = LogStore::open(dir.file()).unwrap();
        assert_eq!(log.records().len(), 1);
        assert_eq!(fs::metadata(dir.file()).unwrap().len(), original_len);
    }

    #[test]
    fn rejects_checksum_corruption() {
        let dir = TestDir::new();
        {
            let mut log = LogStore::open(dir.file()).unwrap();
            log.append(b"payload").unwrap();
        }
        let mut bytes = fs::read(dir.file()).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0x80;
        fs::write(dir.file(), bytes).unwrap();
        assert!(matches!(
            LogStore::open(dir.file()),
            Err(StorageError::CorruptRecord { reason: "checksum mismatch", .. })
        ));
    }

    #[test]
    fn exclusive_lock_prevents_second_writer() {
        let dir = TestDir::new();
        let first = LogStore::open(dir.file()).unwrap();
        assert!(matches!(
            LogStore::open(dir.file()),
            Err(StorageError::DatabaseLocked(_))
        ));
        drop(first);
        let second = LogStore::open(dir.file()).unwrap();
        assert!(second.records().is_empty());
    }

    #[test]
    fn rejects_invalid_header() {
        let dir = TestDir::new();
        fs::write(dir.file(), b"not-a-wal").unwrap();
        assert!(matches!(LogStore::open(dir.file()), Err(StorageError::InvalidHeader)));
    }
}
