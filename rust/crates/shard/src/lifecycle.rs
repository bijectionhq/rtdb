//! Lifecycle decisions over authenticated shard history.

use logkeeper_contract::{Head, Lsn, Refusal, SegmentRef};
use rtdb_log::{
    DatabaseLog, scoped_head::HeadObservation, sealed_frame::{SealedFrame, find_line_frame},
};
use rtdb_shard_proof::PlacedFrameFacts;
use rtdb_unit_store::seal_archive::Archive;
use rtdb_value::{coord::Version, error::{Anomaly, AnomalyCategory, Result}, schema::Schema};

/// Whether the database's authenticated catalog admits the placement family.
pub fn catalog_admits_placement(head: &rtdb_fold_persisted::history::DbHead) -> bool {
    head.admitted_schemas().schemas().any(|(family, _)| family == rtdb_fold_persisted::history::PlacementSnapshot::NAME)
}

/// Resolves a pre-Place fork at the Home anchor of its certified cut.
pub async fn placed_fork_cut_lsn(
    log: &DatabaseLog, observed: &HeadObservation, cut: Version, archive: &Archive<'_>,
) -> Result<Lsn> {
    let head = &observed.head.value;
    let newest = match head {
        Head::Hot { genesis, .. } => {
            let segment = SegmentRef::new(genesis.clone());
            log.segments.query(&segment).await.map_err(rtdb_log::log_error)?.commit
        }
        Head::Cold(_) | Head::End { .. } => head.recorded(),
    };
    let found = find_line_frame(log.database().into(), cut, Lsn(1), newest, &PlacedFrameFacts, |at| {
        fork_frame(log, head, archive, at)
    }).await?;
    found.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE,
        "The fork cut has no retained signed Home anchor"))?.position()
}

async fn fork_frame(log: &DatabaseLog, head: &Head, archive: &Archive<'_>, at: Lsn) -> Result<Option<SealedFrame>> {
    match log.segment_holding_from(head, at).await {
        Ok(Some(segment)) => match log.frame_batch(&segment, at).await {
            Ok(batch) if batch.witness.genesis.db.same_database(&log.db) => return batch.take(at).map(Some),
            Ok(_) => return Err(rtdb_log::log_error(Refusal::Corrupted)),
            Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => {}
            Err(error) => return Err(error),
        },
        Ok(None) => {}
        Err(error) => return Err(rtdb_log::log_error(error)),
    }
    Ok(archive.cut(at).await?.filter(|frame| frame.witness.genesis.db.same_database(&log.db)))
}
