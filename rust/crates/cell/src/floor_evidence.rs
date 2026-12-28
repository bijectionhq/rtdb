//! Evidence for the restorable floor of a durable head.

use rtdb_fold_persisted::durable_roots::StoredRoots;
use rtdb_log::physical::{EMPTY_CHAIN, Head, Lsn, Predecessor, SealedCut, SegmentId, SegmentRef};
use rtdb_log::{DatabaseLog, RootBasis, log_error, restorable_floor::RestorableFloor, scoped_head::HeadObservation};
use rtdb_log::sealed_frame::{SealedBirth, SignedHomeBoundary};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::runtime::{FloorFrameRead, VerifiedFloorFrames};

use crate::stored_seal_history::StoredSealHistory;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor_step;

pub enum FloorEvidence {
    Exact { floor: RestorableFloor, boundary: SignedHomeBoundary },
    Genesis(Option<SegmentId>),
    Fork(SealedBirth),
}

fn floor_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::SEAL_UNAVAILABLE, "The observed restorable floor's evidence is unavailable")
}

pub(crate) async fn restorable_floor(
    log: &DatabaseLog, head: &HeadObservation, history: Option<&StoredSealHistory>,
) -> Result<FloorEvidence> {
    let floor = RestorableFloor::from_head(&head.head).map_err(log_error)?;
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
    created_floor(log, head, history).await
}

/// The evidence of a log whose head shows no floor and no fork.
async fn created_floor(log: &DatabaseLog, head: &HeadObservation, history: Option<&StoredSealHistory>) -> Result<FloorEvidence> {
    let value = &head.head.value;
    if let Head::Sealed { cut, .. } = value && cut.through == Lsn(0) {
        return unwritten_floor(log, cut, None, history).await;
    }
    if let Some(birth) = head.birth(&log.db).map_err(log_error)?.filter(SealedBirth::is_created) {
        return Ok(FloorEvidence::Genesis(Some(birth.witness.genesis.id())));
    }
    followed_floor(log, value, history).await
}

/// The evidence of a database that never held a record of its own. Its log does not tell a fork from a created database, so
/// the root that it was born on does. `opened`: the segment that its first writer opened.
async fn unwritten_floor(
    log: &DatabaseLog, birth: &SealedCut, opened: Option<SegmentId>, history: Option<&StoredSealHistory>,
) -> Result<FloorEvidence> {
    let history = history.ok_or_else(floor_unavailable)?;
    let image = StoredRoots(history.store()).image(&log.db, birth).await?.ok_or_else(floor_unavailable)?;
    if floor_step::is_empty_image(birth.through.0, matches!(image.basis, RootBasis::Empty)) {
        return Ok(FloorEvidence::Genesis(opened));
    }
    Err(floor_unavailable())
}

/// The evidence of the first segment of a log. The first frame in it is the birth of the database, and says whether it is a fork.
async fn first_floor(log: &DatabaseLog, first: &SegmentRef, history: Option<&StoredSealHistory>) -> Result<FloorEvidence> {
    let Predecessor::Empty { opaque_root_digest } = first.genesis.predecessor else { return Err(floor_unavailable()) };
    if let Some(batch) = log.retained_frame_batch(first, first.genesis.base, None).await?.into_option_or_loss()? {
        return Ok(born_floor(SealedBirth::from_batch(batch)?));
    }
    let birth = SealedCut { through: Lsn(0), chain: EMPTY_CHAIN, opaque_root_digest };
    unwritten_floor(log, &birth, Some(first.id), history).await
}

fn born_floor(birth: SealedBirth) -> FloorEvidence {
    if birth.is_forked() { FloorEvidence::Fork(birth) } else { FloorEvidence::Genesis(Some(birth.witness.genesis.id())) }
}

/// Follows an open head's segments to the one that the log started with, and reads the kept evidence where they do not reach it.
async fn followed_floor(log: &DatabaseLog, value: &Head, history: Option<&StoredSealHistory>) -> Result<FloorEvidence> {
    let mut segment = value.segment();
    while let Some(current) = segment {
        if matches!(current.genesis.predecessor, Predecessor::Empty { .. }) { return first_floor(log, &current, history).await; }
        segment = log.predecessor_evidence(&current).await.map_err(log_error)?
            .into_segment_or_loss()?
            .map(|(older, _)| older);
    }
    kept_floor(log, value, history).await
}

/// Reads the birth from the kept frames, and else the first segment from the keepers.
async fn kept_floor(log: &DatabaseLog, value: &Head, history: Option<&StoredSealHistory>) -> Result<FloorEvidence> {
    if let Some(history) = history && let Some(birth) = history.kept_any_birth(log).await? { return Ok(born_floor(birth)); }
    if !matches!(value, Head::Sealed { .. }) { return Err(floor_unavailable()); }
    let (first, _) = log.segment_holding_from(value, Lsn(1)).await.map_err(log_error)?.into_segment_or_loss()?
        .ok_or_else(floor_unavailable)?;
    first_floor(log, &first, history).await
}

/// Resolves a floor version by searching physical positions. Only signed home versions order the search.
pub(crate) async fn exact_floor_frame(
    read: &(impl FloorFrameRead + ?Sized),
    log: &DatabaseLog, head: &HeadObservation, history: Option<&StoredSealHistory>, version: Version,
) -> Result<SignedHomeBoundary> {
    let archive = history.map(|history| history.archive(log));
    read.floor_frame(log, head, archive.as_ref(), version).await?
        .ok_or_else(floor_unavailable)
}
