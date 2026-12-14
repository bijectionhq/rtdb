//! Evidence for the restorable floor of a durable head.

use logkeeper_contract::{Head, Lsn, Predecessor, Refusal, RootBasis, SegmentId};
use rtdb_log::{DatabaseLog, log_error, restorable_floor::RestorableFloor, scoped_head::HeadObservation};
use rtdb_log::sealed_frame::{SealedBirth, SignedHomeBoundary};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::runtime::{FloorFrameRead, VerifiedFloorFrames};

use crate::seal_history::SealHistory;

pub enum FloorEvidence {
    Exact { floor: RestorableFloor, boundary: SignedHomeBoundary },
    Genesis(Option<SegmentId>),
    Fork(SealedBirth),
}

fn floor_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_erasure::errors::SEAL_UNAVAILABLE, "The observed restorable floor's evidence is unavailable")
}

pub(crate) async fn restorable_floor(
    log: &DatabaseLog, head: &HeadObservation, history: Option<&SealHistory>,
) -> Result<FloorEvidence> {
    let floor = RestorableFloor::from_head(&head.head).map_err(log_error)?;
    let value = &head.head.value;
    if floor.position > 0 {
        let boundary = exact_floor_frame(&VerifiedFloorFrames, log, head, history, Version(floor.position)).await?;
        return Ok(FloorEvidence::Exact { floor, boundary });
    }
    if let Some(birth) = head.fork_birth(&log.db).map_err(log_error)? {
        return Ok(FloorEvidence::Fork(birth));
    }
    if log.scoped_heads.is_none()
        && let Some(history) = history
        && let Some(birth) = history.kept_birth(log).await?
    {
        return Ok(FloorEvidence::Fork(birth));
    }
    if matches!(value, Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. })) {
        return Err(floor_unavailable());
    }
    if matches!(value, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(0), .. }, basis: RootBasis::Empty, .. })) {
        return Ok(FloorEvidence::Genesis(None));
    }
    if let Some(birth) = head.birth(&log.db).map_err(log_error)?.filter(SealedBirth::is_created) {
        return Ok(FloorEvidence::Genesis(Some(birth.witness.genesis.id())));
    }
    if let Head::Hot { genesis, .. } = value {
        let mut segment = Some(logkeeper_contract::SegmentRef::new(genesis.clone()));
        while let Some(current) = segment {
            match &current.genesis.predecessor {
                Predecessor::Root { basis: RootBasis::Fork { .. }, .. } if log.scoped_heads.is_none() => {
                    let batch = log.frame_batch(&current, current.genesis.base).await?;
                    return Ok(FloorEvidence::Fork(SealedBirth::from_batch(batch)?));
                }
                Predecessor::Root { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. } => return Err(floor_unavailable()),
                Predecessor::Empty => return Ok(FloorEvidence::Genesis(Some(current.id))),
                _ => {}
            }
            segment = match log.segments.predecessor(&current).await {
                Ok(older) => older,
                Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => None,
                Err(error) => return Err(log_error(error)),
            };
        }
    }
    if let Some(history) = history
        && let Some(frame) = history.kept_frame(log, Lsn(1)).await?
        && matches!(frame.witness.genesis.predecessor, Predecessor::Empty)
    {
        return Ok(FloorEvidence::Genesis(Some(frame.witness.genesis.id())));
    }
    if let Some(checkpoint) = value.checkpoint()
        && checkpoint.genesis().db.same_database(&log.db) && checkpoint.genesis().base == Lsn(1)
    {
        return Ok(FloorEvidence::Genesis(Some(checkpoint.genesis().id())));
    }
    if matches!(value, Head::Cold(..))
        && let Some(segment) = log.segment_holding_from(value, Lsn(1)).await.map_err(log_error)?
        && matches!(segment.genesis.predecessor, Predecessor::Empty)
    {
        return Ok(FloorEvidence::Genesis(Some(segment.id)));
    }
    Err(floor_unavailable())
}

/// Resolves a floor version by searching physical positions. Only signed home versions order the search.
pub(crate) async fn exact_floor_frame(
    read: &(impl FloorFrameRead + ?Sized),
    log: &DatabaseLog, head: &HeadObservation, history: Option<&SealHistory>, version: Version,
) -> Result<SignedHomeBoundary> {
    let archive = history.map(|history| history.archive(log));
    read.floor_frame(log, head, archive.as_ref(), version).await?
        .ok_or_else(floor_unavailable)
}
