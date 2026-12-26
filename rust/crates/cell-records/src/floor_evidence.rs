//! Evidence for the restorable floor of a durable head.

use logkeeper_contract::{Head, Lsn, Predecessor, RootBasis, SegmentId};
use rtdb_log::{DatabaseLog, log_error, restorable_floor::RestorableFloor, scoped_head::HeadObservation};
use rtdb_log::sealed_frame::{SealedBirth, SignedHomeBoundary};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::runtime::{FloorFrameRead, VerifiedFloorFrames};

use crate::seal_history::SealHistory;

#[path = "floor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor_step;
use floor_step::FirstSegment;

pub enum FloorEvidence {
    Exact { floor: RestorableFloor, boundary: SignedHomeBoundary },
    Genesis(Option<SegmentId>),
    Fork(SealedBirth),
}

fn floor_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_erasure::errors::SEAL_UNAVAILABLE, "The observed restorable floor's evidence is unavailable")
}

pub async fn restorable_floor(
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
    if log.scoped_heads().is_none()
        && let Some(history) = history
        && let Some(birth) = history.kept_birth(log).await?
    {
        return Ok(FloorEvidence::Fork(birth));
    }
    if matches!(value, Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. })) {
        return Err(floor_unavailable());
    }
    created_floor(log, head, history).await
}

/// The evidence that a log without a floor of its own or an inherited one was created empty.
async fn created_floor(log: &DatabaseLog, head: &HeadObservation, history: Option<&SealHistory>) -> Result<FloorEvidence> {
    let value = &head.head.value;
    if let Head::Cold(logkeeper_contract::ColdImage { cut, basis, .. }) = value
        && floor_step::is_empty_image(cut.through.0, matches!(basis, RootBasis::Empty))
    {
        return Ok(FloorEvidence::Genesis(None));
    }
    if let Some(birth) = head.birth(&log.db).map_err(log_error)?.filter(SealedBirth::is_created) {
        return Ok(FloorEvidence::Genesis(Some(birth.witness.genesis.id())));
    }
    followed_floor(log, value, history).await
}

/// Follows a hot head's segments to the one that the log started with, and reads the kept evidence where they do not reach it.
async fn followed_floor(log: &DatabaseLog, value: &Head, history: Option<&SealHistory>) -> Result<FloorEvidence> {
    if let Head::Hot { genesis, .. } = value {
        let mut segment = Some(logkeeper_contract::SegmentRef::new(genesis.clone()));
        while let Some(current) = segment {
            match &current.genesis.predecessor {
                Predecessor::Root { basis: RootBasis::Fork { .. }, .. } if log.scoped_heads().is_none() => {
                    let batch = log.frame_batch(&current, current.genesis.base).await?;
                    return Ok(FloorEvidence::Fork(SealedBirth::from_batch(batch)?));
                }
                Predecessor::Root { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. } => return Err(floor_unavailable()),
                Predecessor::Empty => return Ok(FloorEvidence::Genesis(Some(current.id))),
                _ => {}
            }
            segment = log.predecessor_evidence(&current).await.map_err(log_error)?
                .into_segment_or_loss()?
                .map(|(older, _)| older);
        }
    }
    kept_floor(log, value, history).await
}

/// Reads the first segment from the kept frames, the head's checkpoint or the keepers, in this order.
async fn kept_floor(log: &DatabaseLog, value: &Head, history: Option<&SealHistory>) -> Result<FloorEvidence> {
    if let Some(history) = history
        && let Some(frame) = history.kept_frame(log, Lsn(1)).await?
        && matches!(frame.witness.genesis.predecessor, Predecessor::Empty)
    {
        return Ok(FloorEvidence::Genesis(Some(frame.witness.genesis.id())));
    }
    let checkpoint = value.checkpoint();
    let checkpoint_first = checkpoint.as_ref().map(|held| {
        floor_step::is_first_segment(held.genesis().db.same_database(&log.db), held.genesis().base.0)
    });
    match floor_step::first_segment(checkpoint_first, matches!(value, Head::Cold(..))) {
        FirstSegment::Checkpoint => Ok(FloorEvidence::Genesis(checkpoint.map(|held| held.genesis().id()))),
        FirstSegment::LookedUp => looked_up_floor(log, value).await,
        FirstSegment::Unavailable => Err(floor_unavailable()),
    }
}

/// Reads the segment that holds the first position from the keepers.
async fn looked_up_floor(log: &DatabaseLog, value: &Head) -> Result<FloorEvidence> {
    if let Some((segment, _)) = log.segment_holding_from(value, Lsn(1)).await.map_err(log_error)?.into_segment_or_loss()?
        && matches!(segment.genesis.predecessor, Predecessor::Empty)
    {
        return Ok(FloorEvidence::Genesis(Some(segment.id)));
    }
    Err(floor_unavailable())
}

/// Resolves a floor version by searching physical positions. Only signed home versions order the search.
pub async fn exact_floor_frame(
    read: &(impl FloorFrameRead + ?Sized),
    log: &DatabaseLog, head: &HeadObservation, history: Option<&SealHistory>, version: Version,
) -> Result<SignedHomeBoundary> {
    let archive = history.map(|history| history.archive(log));
    read.floor_frame(log, head, archive.as_ref(), version).await?
        .ok_or_else(floor_unavailable)
}
