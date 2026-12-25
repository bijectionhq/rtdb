//! Protocol-tagged framing for the peer and gossip wire protocols.

use rtdb_value::error::{Anomaly, Result};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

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
            .map_err(|e| Anomaly::from_code(rtdb_cell_records::errors::PEER_CODEC, e.to_string()))?;
        let total = 2 + protocol.len() + body.len();
        if total > MAX_PEER_FRAME_BYTES {
            return Err(frame_size());
        }
        let length = u32::try_from(total).map_err(|_| frame_size())?;
        Ok(Self { protocol, body, length })
    }

    pub async fn write(self, stream: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        let proto_len = u16::try_from(self.protocol.len()).map_err(|_| frame_size())?;
        stream.write_all(&self.length.to_be_bytes()).await.map_err(io_error)?;
        stream.write_all(&proto_len.to_be_bytes()).await.map_err(io_error)?;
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
    let total = u32::from_be_bytes(len_buf);
    if total < 2 || total as usize > MAX_PEER_FRAME_BYTES {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::PEER_MALFORMED_FRAME, "Invalid peer frame length"));
    }
    let buf = rtdb_net::read_stated(stream, total, MAX_PEER_FRAME_BYTES).await.map_err(io_error)?;
    let Some((protocol, body)) = buf.split_first_chunk::<2>()
        .and_then(|(proto_len, rest)| rest.split_at_checked(usize::from(u16::from_be_bytes(*proto_len))))
    else {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::PEER_MALFORMED_FRAME, "Truncated protocol header"));
    };
    let protocol = std::str::from_utf8(protocol)
        .map_err(|_| Anomaly::from_code(rtdb_cell_records::errors::PEER_MALFORMED_FRAME, "Non-UTF8 protocol header"))?;
    if protocol != expected_protocol {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::PROTOCOL_MISMATCH, format!("Expected peer protocol {expected_protocol}, received {protocol}")));
    }
    serde_json::from_slice(body)
        .map_err(|e| Anomaly::from_code(rtdb_cell_records::errors::PEER_MALFORMED_FRAME, e.to_string()))
}

fn frame_size() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::FRAME_SIZE, "Peer frame exceeds maximum size")
}

fn io_error(error: std::io::Error) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::IO, error.to_string())
}
