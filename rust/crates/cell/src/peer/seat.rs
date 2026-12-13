//! One authenticated anchored request over the pool's existing peer front.

use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_database::transaction::AnchoredRequest;
use rtdb_identity::{Certified, PoolAddress, PoolRole};
use rtdb_net::{NetStream, timeout};
use rtdb_store::register::Pool;
use rtdb_tx::transact::{Receipt, peer as codec};
use rtdb_value::{
    coord::DatabaseId,
    error::{Anomaly, Result},
    id::Place,
    labels::ReaderScope,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{Dialer, REQUEST_WITHIN, unreachable};
use crate::{rank::Candidate, routing::seats::{ForwardedSeat, SeatReply}};

pub(crate) const ALPN: &str = "rtdb-seat/1";
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForwardSeat {
    pub database: DatabaseId,
    pub seat: ForwardedSeat,
    pub place: Place,
    pub action: SeatAction,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum SeatAction {
    Transact { scope: ReaderScope, namespace: [u8; 32] },
    Status { key: Vec<u8>, namespace: [u8; 32] },
    InternalTransact { scope: ReaderScope },
}

#[derive(Serialize, Deserialize)]
pub(crate) enum SeatAnswer {
    Ready,
    Receipt,
    Moved,
    Refused(Anomaly),
}

pub(crate) fn admits(own: &PoolAddress, peer: &Certified) -> bool {
    peer.role == PoolRole::Member && !own.is_control() && !peer.scope.is_control() && peer.scope.cell == own.cell
}

impl Dialer {
    /// Certifies the exact member before disclosing the already admitted request or its authority.
    pub async fn forward_seat(
        &self, pool: &Pool, member: &Candidate, database: DatabaseId, seat: ForwardedSeat, place: Place,
        request: &AnchoredRequest, memory: &Arc<MemoryBudget>, record_facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<SeatReply<Receipt>> {
        let addr = member.record.addr();
        let (mut stream, peer) = self.dial_alpn(addr, ALPN).await?;
        if peer.role != PoolRole::Member
            || peer.scope.pool() != pool.as_str()
            || peer.node.to_string() != member.record.node.as_str()
            || member.record.writer_key() != Some(peer.key)
        {
            return Err(Anomaly::from_code(crate::errors::PEER_IDENTITY, "The peer does not hold the routed member's identity"));
        }
        let action = match request {
            AnchoredRequest::Transact { visibility, namespace, .. } => SeatAction::Transact {
                scope: visibility.read_scope().clone(), namespace: *namespace,
            },
            AnchoredRequest::Status { key, namespace } => SeatAction::Status { key: key.clone(), namespace: *namespace },
            AnchoredRequest::InternalTransact { visibility, .. } => SeatAction::InternalTransact {
                scope: visibility.as_ref().map_or(ReaderScope::Unrestricted, |visibility| visibility.read_scope().clone()),
            },
        };
        timeout(self.network.monotonic().as_ref(), REQUEST_WITHIN, async {
            crate::peer_protocol::write_frame(&mut stream, ALPN, &ForwardSeat { database, seat, place, action }).await?;
            if let AnchoredRequest::Transact { request, .. } | AnchoredRequest::InternalTransact { request, .. } = request {
                match read_answer(&mut stream).await? {
                    SeatAnswer::Ready => write_body(&mut stream, &codec::encode(request)?).await?,
                    SeatAnswer::Refused(error) => return Err(error),
                    _ => return Err(unexpected()),
                }
            }
            Ok(())
        }).await.ok_or_else(|| unreachable(addr))??;
        match read_answer(&mut stream).await? {
            SeatAnswer::Receipt => {
                let (bytes, _funded) = read_body(&mut stream, memory).await?;
                Ok(SeatReply::Answered(codec::decode_receipt(&bytes, record_facts)?))
            }
            SeatAnswer::Moved => {
                let (bytes, _funded) = read_body(&mut stream, memory).await?;
                Ok(SeatReply::Moved { placement: Box::new(rtdb_fold_persisted::history::ShardPlacement::decode_placement(&bytes)?) })
            }
            SeatAnswer::Refused(error) => Err(error),
            SeatAnswer::Ready => Err(unexpected()),
        }
    }
}

pub(crate) async fn write_reply(stream: &mut NetStream, reply: Result<SeatReply<Receipt>>) -> Result<()> {
    let (answer, bytes) = match reply {
        Ok(SeatReply::Answered(receipt)) => (SeatAnswer::Receipt, codec::encode_receipt(&receipt)?),
        Ok(SeatReply::Moved { placement }) => (SeatAnswer::Moved, placement.encode_placement()?),
        Err(error) => return write_answer(stream, &SeatAnswer::Refused(error)).await,
    };
    check_body_len(bytes.len())?;
    write_answer(stream, &answer).await?;
    write_body(stream, &bytes).await
}

async fn read_answer(stream: &mut NetStream) -> Result<SeatAnswer> {
    crate::peer_protocol::read_frame(stream, ALPN).await
}

pub(crate) async fn write_answer(stream: &mut NetStream, answer: &SeatAnswer) -> Result<()> {
    crate::peer_protocol::write_frame(stream, ALPN, answer).await
}

pub(crate) async fn read_body(
    stream: &mut (impl tokio::io::AsyncRead + Unpin), memory: &Arc<MemoryBudget>,
) -> Result<(Vec<u8>, Arc<MemoryReservation>)> {
    let length = stream.read_u32().await.map_err(io)? as usize;
    check_body_len(length)?;
    let funding = memory.reserve(length)?;
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await.map_err(io)?;
    Ok((bytes, funding))
}

async fn write_body(stream: &mut (impl tokio::io::AsyncWrite + Unpin), bytes: &[u8]) -> Result<()> {
    check_body_len(bytes.len())?;
    stream.write_u32(bytes.len() as u32).await.map_err(io)?;
    stream.write_all(bytes).await.map_err(io)?;
    stream.flush().await.map_err(io)
}

fn check_body_len(length: usize) -> Result<()> {
    if length > MAX_BODY_BYTES {
        return Err(Anomaly::from_code(crate::errors::FRAME_SIZE, "The seated peer's body exceeds its maximum size"));
    }
    Ok(())
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::from_code(crate::errors::IO, error.to_string()) }

fn unexpected() -> Anomaly { Anomaly::from_code(crate::errors::UNEXPECTED_ANSWER, "Unexpected answer to an anchored peer request") }

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn forwarded_body_size_and_memory_are_checked_before_reading_payload() {
        let (mut tx, mut rx) = duplex(64);
        let budget = MemoryBudget::new(4);
        tx.write_u32((MAX_BODY_BYTES + 1) as u32).await.unwrap();
        assert_eq!(read_body(&mut rx, &budget).await.unwrap_err().code, crate::errors::FRAME_SIZE);
        tx.write_u32(5).await.unwrap();
        assert!(read_body(&mut rx, &budget).await.is_err());
        write_body(&mut tx, &[1, 2, 3, 4]).await.unwrap();
        let (body, funding) = read_body(&mut rx, &budget).await.unwrap();
        assert_eq!(body, [1, 2, 3, 4]);
        assert_eq!(budget.available_bytes(), 0);
        drop(funding);
        assert_eq!(budget.available_bytes(), 4);
    }
}
