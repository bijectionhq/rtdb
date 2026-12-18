//! Passive reads of original frame and birth evidence on the Home log.

use logkeeper_contract::{Lsn, Replication, SegmentRef};
use rtdb_log::{
    DatabaseLog,
    scoped_head::HeadObservation,
    sealed_frame::{SealedBirth, SealedFrame},
};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

/// A nominated live segment is only a locator. The batch opens the frame at its signed position.
/// Returns `Ok(None)` ONLY when the frame is legitimately released (trimmed/dropped under a covering
/// checkpoint) or uncommitted; surfaces explicit history loss (`rtdb/history-lost`) and propagates
/// transient outages fail-closed.
pub async fn segment_frame(log: &DatabaseLog, segment: &SegmentRef, at: Lsn, segment_end: Option<Lsn>) -> Result<Option<SealedFrame>> {
    log.retained_frame_batch(segment, at, segment_end).await?
        .into_option_or_loss()?
        .map(|batch| batch.take(at))
        .transpose()
}

/// Read the seal from the segment chain of the checked head, preserving authentic release vs explicit loss
/// and propagating transient keeper or key-home outages fail-closed.
pub async fn live_frame(log: &DatabaseLog, head: &HeadObservation, at: Lsn) -> Result<Option<SealedFrame>> {
    log.observed_frame_batch(head, at).await?
        .into_option_or_loss()?
        .map(|batch| batch.take(at))
        .transpose()
}

pub async fn archived_frame(store: &UnitStore, domain: &str, database: Uuid, at: Lsn, replication: Replication) -> Result<Option<SealedFrame>> {
    Archive::new(store, domain, database, replication).cut(at).await
}

/// Open the original singleton proof, with the caller's existing lineage admission.
pub async fn archived_birth(
    archive: &Archive<'_>, admits: impl FnOnce(&logkeeper_contract::DbRef) -> bool,
) -> Result<Option<SealedBirth>> {
    let Some((frame, witness)) = archive.birth().await? else { return Ok(None); };
    if !admits(&witness.genesis.db) {
        return Ok(None);
    }
    let birth = SealedBirth { witness, frame };
    birth.verify()?;
    Ok(Some(birth))
}
