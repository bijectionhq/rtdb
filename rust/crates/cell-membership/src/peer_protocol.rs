//! Protocol-tagged framing for the peer and gossip wire protocols.

use rtdb_value::error::{Anomaly, Result};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[path = "frame_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_step;
#[path = "peer_protocol_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_protocol_step;

/// Maximum framed peer message size (64 KiB).
pub const MAX_PEER_FRAME_BYTES: usize = 64 << 10;

/// Shared length-prefixed framing over any async stream (replaces duplicated framing, I05-54).
pub async fn write_frame<T: Serialize>(
    stream: &mut (impl AsyncWrite + Unpin),
    protocol: &str,
    message: &T,
) -> Result<()> {
    PreparedFrame::encode(protocol, message)?.write(stream).await
}

/// A framed payload whose length and encoding have already been checked.
pub struct PreparedFrame<'a> {
    protocol: &'a str,
    body: Vec<u8>,
    length: u32,
}

impl<'a> PreparedFrame<'a> {
    pub fn encode<T: Serialize>(protocol: &'a str, message: &T) -> Result<Self> {
        let body = serde_json::to_vec(message)
            .map_err(|e| Anomaly::from_code(rtdb_cell_registers::errors::PEER_CODEC, e.to_string()))?;
        let length = frame_step::framed_bytes(protocol.len(), body.len(), MAX_PEER_FRAME_BYTES).ok_or_else(frame_size)?;
        Ok(Self { protocol, body, length })
    }

    pub async fn write(self, stream: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        let (high, low) = frame_step::protocol_header(self.protocol.len()).ok_or_else(frame_size)?;
        stream.write_all(&peer_protocol_step::length_prefix(self.length)).await.map_err(io_error)?;
        stream.write_all(&[high, low]).await.map_err(io_error)?;
        stream.write_all(self.protocol.as_bytes()).await.map_err(io_error)?;
        stream.write_all(&self.body).await.map_err(io_error)?;
        stream.flush().await.map_err(io_error)?;
        Ok(())
    }
}

/// Reads and validates one framed message for `expected_protocol`, returning a typed refusal on
/// malformed or mismatched protocol frames.
pub async fn read_frame<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
    expected_protocol: &str,
) -> Result<T> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.map_err(io_error)?;
    let total = peer_protocol_step::stated_length(len_buf);
    if !frame_step::length_admitted(total, MAX_PEER_FRAME_BYTES) {
        return Err(malformed("Invalid peer frame length"));
    }
    let buf = rtdb_net::read_stated(stream, total, MAX_PEER_FRAME_BYTES).await.map_err(io_error)?;
    let end = frame_step::protocol_end(&buf).ok_or_else(|| malformed("Truncated protocol header"))?;
    let (header, body) = buf.split_at(end);
    let protocol = std::str::from_utf8(header.split_at(2).1).map_err(|_| malformed("Non-UTF8 protocol header"))?;
    if !frame_step::same_protocol(protocol.as_bytes(), expected_protocol.as_bytes()) {
        return Err(Anomaly::from_code(rtdb_cell_registers::errors::PROTOCOL_MISMATCH, format!("Expected peer protocol {expected_protocol}, received {protocol}")));
    }
    serde_json::from_slice(body)
        .map_err(|e| malformed(&e.to_string()))
}

fn malformed(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::PEER_MALFORMED_FRAME, message)
}

fn frame_size() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::FRAME_SIZE, "Peer frame exceeds maximum size")
}

fn io_error(error: std::io::Error) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::IO, error.to_string())
}
