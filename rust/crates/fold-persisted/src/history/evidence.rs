//! Passive reads of original frame and birth evidence on the Home log.

use logkeeper_contract::{Lsn, Replication, SegmentRef};
use rtdb_log::{
    DatabaseLog,
    scoped_head::HeadObservation,
    sealed_frame::{SealedBirth, SealedFrame},
};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{AnomalyCategory, Result};
use uuid::Uuid;

/// A nominated live segment is only a locator. The batch opens the frame at its signed position.
pub async fn segment_frame(log: &DatabaseLog, segment: &SegmentRef, at: Lsn) -> Result<Option<SealedFrame>> {
    match log.frame_batch(segment, at).await {
        Ok(batch) => batch.take(at).map(Some),
        Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Read the seal from the segment chain of the checked head.
pub async fn live_frame(log: &DatabaseLog, head: &HeadObservation, at: Lsn) -> Result<Option<SealedFrame>> {
    match log.observed_frame_batch(head, at).await {
        Ok(batch) => batch.map(|batch| batch.take(at)).transpose(),
        Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => Ok(None),
        Err(error) => Err(error),
    }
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
