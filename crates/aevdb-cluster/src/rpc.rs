//! Authenticated, bounded peer-RPC wire protocol primitives.
//!
//! This module defines the transport frame used by the future OpenRaft network
//! factory. It is deliberately not advertised as a complete Raft transport:
//! connection management, peer identity provisioning, TLS, and OpenRaft RPC
//! trait integration are separate responsibilities.
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::io::{self, Read, Write};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

type HmacSha256 = Hmac<Sha256>;
const MAGIC: &[u8; 8] = b"AEVRPC01";
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAC_BYTES: usize = 32;

/// Protocol-level peer request. Snapshot data is chunked to bound memory use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerRequest {
    /// Versioned OpenRaft RPC payload transported inside the authenticated frame.
    RaftRpc { method: String, payload: Vec<u8> },
    Vote { term: u64, candidate_id: u64, last_log_index: u64, last_log_term: u64 },
    Append { term: u64, leader_id: u64, previous_index: u64, previous_term: u64, leader_commit: u64, entries: Vec<Vec<u8>> },
    SnapshotBegin { transfer_id: [u8; 16], total_bytes: u64, checksum: [u8; 32], vote: Vec<u8>, metadata: Vec<u8> },
    SnapshotChunk { transfer_id: [u8; 16], offset: u64, total_bytes: u64, checksum: [u8; 32], final_chunk: bool, bytes: Vec<u8> },
    InstallSnapshot { transfer_id: [u8; 16] },
}

/// Response envelope for peer requests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerResponse {
    /// OpenRaft RPC response payload.
    RaftRpc { payload: Vec<u8> },
    Vote { term: u64, granted: bool },
    Append { term: u64, success: bool, matched_index: u64 },
    SnapshotChunkAccepted { transfer_id: [u8; 16], next_offset: u64 },
    SnapshotInstalled { payload: Vec<u8> },
    Rejected { code: u16 },
}

/// Authenticated request/response payload. The request ID supports retry deduplication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerFrame<T> {
    pub protocol_version: u16,
    pub request_id: [u8; 16],
    pub sender_id: u64,
    pub receiver_id: u64,
    pub body: T,
}

impl<T> PeerFrame<T> {
    pub fn validate(&self) -> io::Result<()> {
        if self.protocol_version != 1 || self.sender_id == 0 || self.receiver_id == 0
            || self.request_id.iter().all(|b| *b == 0) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid peer frame header"));
        }
        Ok(())
    }
}

/// Writes one length-delimited, HMAC-SHA256 authenticated frame.
pub fn write_frame<W: Write, T: Serialize>(writer: &mut W, frame: &PeerFrame<T>, key: &[u8]) -> io::Result<()> {
    frame.validate()?;
    if key.len() < 32 { return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer key must contain at least 32 bytes")); }
    let payload = serde_json::to_vec(frame).map_err(io::Error::other)?;
    if payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer frame exceeds size limit"));
    }
    let mut mac = HmacSha256::new_from_slice(key).map_err(io::Error::other)?;
    mac.update(MAGIC);
    mac.update(&(payload.len() as u32).to_be_bytes());
    mac.update(&payload);
    writer.write_all(MAGIC)?;
    writer.write_all(&(payload.len() as u32).to_be_bytes())?;
    writer.write_all(&payload)?;
    writer.write_all(&mac.finalize().into_bytes())?;
    writer.flush()
}

/// Reads and authenticates one frame before deserializing untrusted bytes.
pub fn read_frame<R: Read, T: for<'de> Deserialize<'de>>(reader: &mut R, key: &[u8]) -> io::Result<PeerFrame<T>> {
    if key.len() < 32 { return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer key must contain at least 32 bytes")); }
    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic)?;
    if &magic != MAGIC { return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid peer protocol magic")); }
    let mut length = [0u8; 4];
    reader.read_exact(&mut length)?;
    let size = u32::from_be_bytes(length) as usize;
    if size == 0 || size > MAX_FRAME_BYTES { return Err(io::Error::new(io::ErrorKind::InvalidData, "peer frame size is invalid")); }
    let mut payload = vec![0; size];
    reader.read_exact(&mut payload)?;
    let mut received = [0u8; MAC_BYTES];
    reader.read_exact(&mut received)?;
    let mut mac = HmacSha256::new_from_slice(key).map_err(io::Error::other)?;
    mac.update(&magic);
    mac.update(&length);
    mac.update(&payload);
    mac.verify_slice(&received).map_err(|_| io::Error::new(io::ErrorKind::PermissionDenied, "peer frame authentication failed"))?;
    let frame: PeerFrame<T> = serde_json::from_slice(&payload).map_err(io::Error::other)?;
    frame.validate()?;
    Ok(frame)
}

/// Asynchronous counterpart of `write_frame`, for Tokio TCP streams.
pub async fn write_frame_async<W, T>(writer: &mut W, frame: &PeerFrame<T>, key: &[u8]) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    frame.validate()?;
    if key.len() < 32 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer key must contain at least 32 bytes"));
    }
    let payload = serde_json::to_vec(frame).map_err(io::Error::other)?;
    if payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer frame exceeds size limit"));
    }
    let length = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "peer frame length overflow"))?
        .to_be_bytes();
    let mut mac = HmacSha256::new_from_slice(key).map_err(io::Error::other)?;
    mac.update(MAGIC);
    mac.update(&length);
    mac.update(&payload);
    writer.write_all(MAGIC).await?;
    writer.write_all(&length).await?;
    writer.write_all(&payload).await?;
    writer.write_all(&mac.finalize().into_bytes()).await?;
    writer.flush().await
}

/// Asynchronous counterpart of `read_frame`; authentication precedes deserialization.
pub async fn read_frame_async<R, T>(reader: &mut R, key: &[u8]) -> io::Result<PeerFrame<T>>
where
    R: AsyncRead + Unpin,
    T: for<'de> Deserialize<'de>,
{
    if key.len() < 32 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "peer key must contain at least 32 bytes"));
    }
    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic).await?;
    if &magic != MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid peer protocol magic"));
    }
    let mut length = [0u8; 4];
    reader.read_exact(&mut length).await?;
    let size = u32::from_be_bytes(length) as usize;
    if size == 0 || size > MAX_FRAME_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "peer frame size is invalid"));
    }
    let mut payload = vec![0; size];
    reader.read_exact(&mut payload).await?;
    let mut received = [0u8; MAC_BYTES];
    reader.read_exact(&mut received).await?;
    let mut mac = HmacSha256::new_from_slice(key).map_err(io::Error::other)?;
    mac.update(&magic);
    mac.update(&length);
    mac.update(&payload);
    mac.verify_slice(&received)
        .map_err(|_| io::Error::new(io::ErrorKind::PermissionDenied, "peer frame authentication failed"))?;
    let frame: PeerFrame<T> = serde_json::from_slice(&payload).map_err(io::Error::other)?;
    frame.validate()?;
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn sample() -> PeerFrame<PeerRequest> {
        PeerFrame { protocol_version: 1, request_id: [7; 16], sender_id: 1, receiver_id: 2,
            body: PeerRequest::Vote { term: 4, candidate_id: 1, last_log_index: 9, last_log_term: 3 } }
    }

    #[tokio::test]
    async fn asynchronous_authenticated_frame_round_trips() {
        let key = vec![0x39; 32];
        let frame = PeerFrame {
            protocol_version: 1,
            request_id: [9; 16],
            sender_id: 4,
            receiver_id: 8,
            body: PeerRequest::SnapshotBegin {
                transfer_id: [7; 16],
                total_bytes: 2048,
                checksum: [3; 32],
                vote: vec![1, 2, 3],
                metadata: vec![4, 5, 6],
            },
        };
        let (mut writer, mut reader) = tokio::io::duplex(64 * 1024);
        let write_key = key.clone();
        let write_frame = frame.clone();
        let writing = async move {
            write_frame_async(&mut writer, &write_frame, &write_key).await
        };
        let reading = read_frame_async::<_, PeerRequest>(&mut reader, &key);
        let (written, received) = tokio::join!(writing, reading);
        written.unwrap();
        assert_eq!(received.unwrap(), frame);
    }

    #[test]
    fn authenticated_frame_round_trips() {
        let key = [0x5a; 32];
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &sample(), &key).unwrap();
        let decoded: PeerFrame<PeerRequest> = read_frame(&mut Cursor::new(bytes), &key).unwrap();
        assert_eq!(decoded, sample());
    }

    #[test]
    fn tampering_and_wrong_keys_are_rejected() {
        let key = [0x5a; 32];
        let mut bytes = Vec::new();
        write_frame(&mut bytes, &sample(), &key).unwrap();
        let payload_byte = 12;
        bytes[payload_byte] ^= 1;
        assert_eq!(read_frame::<_, PeerRequest>(&mut Cursor::new(bytes), &key).unwrap_err().kind(), io::ErrorKind::PermissionDenied);

        let mut bytes = Vec::new();
        write_frame(&mut bytes, &sample(), &key).unwrap();
        assert_eq!(read_frame::<_, PeerRequest>(&mut Cursor::new(bytes), &[0x33; 32]).unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn rejects_oversized_frames_before_allocation() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&((MAX_FRAME_BYTES as u32) + 1).to_be_bytes());
        assert_eq!(read_frame::<_, PeerRequest>(&mut Cursor::new(bytes), &[1; 32]).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
}
