//! Per-protocol typed peer request/answer pairs sharing one framed channel
//! (Pass C §2, §4, I05-26, I05-54).
//!
//! Replaces the single `peer::Request`/`peer::Answer` grab-bag and eliminates runtime answer-kind
//! mismatches so each protocol carries its own closed request and answer types.

use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::name::DatabaseName;
use crate::records::LifecycleOutcome;

/// Maximum framed peer message size (64 KiB).
pub const MAX_PEER_FRAME_BYTES: usize = 64 << 10;

/// One protocol bound to its own typed `Request` and `Answer` types.
pub trait PeerProtocol {
    const PROTOCOL_ID: &'static str;
    type Request: Serialize + DeserializeOwned + Send + Sync;
    type Answer: Serialize + DeserializeOwned + Send + Sync;
}

/// Shared length-prefixed framing over any async stream (replaces duplicated framing, I05-54).
pub async fn write_frame<T: Serialize>(
    stream: &mut (impl AsyncWrite + Unpin),
    protocol: &str,
    message: &T,
) -> Result<()> {
    let body = serde_json::to_vec(message)
        .map_err(|e| Anomaly::fault("rtdb.peer/codec", e.to_string()))?;
    let total = 2 + protocol.len() + body.len();
    if total > MAX_PEER_FRAME_BYTES {
        return Err(Anomaly::incorrect("rtdb.peer/frame-size", "Peer frame exceeds maximum size"));
    }
    let len = u32::try_from(total).expect("checked frame length");
    let proto_len = u16::try_from(protocol.len()).expect("bounded protocol id");
    stream.write_all(&len.to_be_bytes()).await.map_err(io_error)?;
    stream.write_all(&proto_len.to_be_bytes()).await.map_err(io_error)?;
    stream.write_all(protocol.as_bytes()).await.map_err(io_error)?;
    stream.write_all(&body).await.map_err(io_error)?;
    stream.flush().await.map_err(io_error)?;
    Ok(())
}

/// Reads and validates one framed message for `expected_protocol`, returning a typed refusal on
/// malformed or mismatched protocol frames.
pub async fn read_frame<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
    expected_protocol: &str,
) -> Result<T> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.map_err(io_error)?;
    let total = u32::from_be_bytes(len_buf) as usize;
    if total < 2 || total > MAX_PEER_FRAME_BYTES {
        return Err(Anomaly::incorrect("rtdb.peer/malformed-frame", "Invalid peer frame length"));
    }
    let mut buf = vec![0u8; total];
    stream.read_exact(&mut buf).await.map_err(io_error)?;
    let proto_len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    if 2 + proto_len > buf.len() {
        return Err(Anomaly::incorrect("rtdb.peer/malformed-frame", "Truncated protocol header"));
    }
    let protocol = std::str::from_utf8(&buf[2..2 + proto_len])
        .map_err(|_| Anomaly::incorrect("rtdb.peer/malformed-frame", "Non-UTF8 protocol header"))?;
    if protocol != expected_protocol {
        return Err(Anomaly::incorrect(
            "rtdb.peer/protocol-mismatch",
            format!("Expected peer protocol {expected_protocol}, received {protocol}"),
        ));
    }
    serde_json::from_slice(&buf[2 + proto_len..])
        .map_err(|e| Anomaly::incorrect("rtdb.peer/malformed-frame", e.to_string()))
}

fn io_error(error: std::io::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.peer/io", error.to_string())
}

/// Node placement protocol (`Move`, `Takeover`, `SealHandoff`, `Drain`).
pub struct PlacementProtocol;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementRequest {
    Move { db: Db, to_node: Option<String> },
    Takeover { db: Db },
    SealHandoff { db: Db, handed_version: u64, last_writer: [u8; 32] },
    Drain,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlacementAnswer {
    Done,
    Seated { version: u64 },
    Redirect { writer_key: [u8; 32] },
    Refused { code: String, message: String },
}

impl PeerProtocol for PlacementProtocol {
    const PROTOCOL_ID: &'static str = "rtdb.peer.placement.v1";
    type Request = PlacementRequest;
    type Answer = PlacementAnswer;
}

/// Lifecycle act protocol between `LifecycleDesk` (control) and `LifecycleActs` (holding node).
pub struct LifecycleProtocol;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecyclePeerRequest {
    Create { name: DatabaseName, db: Db, window_secs: u64 },
    Drop { name: DatabaseName, db: Db },
    Resume { db: Db, expected_position: u64, expected_version: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecyclePeerAnswer {
    pub outcome: LifecycleOutcome,
}

impl PeerProtocol for LifecycleProtocol {
    const PROTOCOL_ID: &'static str = "rtdb.peer.lifecycle.v1";
    type Request = LifecyclePeerRequest;
    type Answer = LifecyclePeerAnswer;
}

/// Operator admin protocol to the control process.
pub struct AdminProtocol;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdminRequest {
    Resolve { name: DatabaseName },
    MovePool { name: DatabaseName, to_pool: Pool },
    ClearQuarantine { name: DatabaseName, db: Db, seal: Vec<u8> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdminAnswer {
    Done,
    Resolved { name: DatabaseName, db: Option<Db> },
    Refused { code: String, message: String },
}

impl PeerProtocol for AdminProtocol {
    const PROTOCOL_ID: &'static str = "rtdb.peer.admin.v1";
    type Request = AdminRequest;
    type Answer = AdminAnswer;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn framed_peer_channel_enforces_per_protocol_types_and_rejects_mismatches() {
        let (mut tx, mut rx) = tokio::io::duplex(4096);
        let req = PlacementRequest::Takeover { db: Db(uuid::Uuid::from_u128(5)) };
        write_frame(&mut tx, PlacementProtocol::PROTOCOL_ID, &req).await.unwrap();
        let decoded: PlacementRequest = read_frame(&mut rx, PlacementProtocol::PROTOCOL_ID).await.unwrap();
        assert_eq!(decoded, req);

        // Protocol mismatch is refused cleanly.
        write_frame(&mut tx, PlacementProtocol::PROTOCOL_ID, &req).await.unwrap();
        let err = read_frame::<AdminRequest>(&mut rx, AdminProtocol::PROTOCOL_ID).await.unwrap_err();
        assert_eq!(err.code, "rtdb.peer/protocol-mismatch");
    }
}
