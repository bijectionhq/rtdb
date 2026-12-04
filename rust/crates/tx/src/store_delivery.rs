//! Validates Store deliveries against the folded head and any unapplied log suffix.

use std::sync::Arc;

use rtdb_keys::storage::cache::BufferPool;
use rtdb_format::db_log::Record;
use rtdb_fold::head::HeadState;
use rtdb_fold::persisted::{ReadKey, prefetch};
use rtdb_fold::table_catalog::{Limits, UnpublishedBudget};
use rtdb_fold::meta::store_rows::store_table;
use rtdb_types::store::read::KeyRange;
use rtdb_fold::store::{StoreView, closure_fence::{ClosureMarkerReads, check_unapplied_closures, closure_marker_ranges, needs_closure_check}};
use rtdb_log::{DbLogError, db_log::{DbLog, db_log_error, log_head_regressed, log_record_regressed, next}};
use rtdb_types::{Anomaly, Result, rtdb_v1::Basis};

use crate::{log_entry::{AppliedLogHead, RecordLog}, transact::{Effect, TransactionRecord}};

/// Validate a materialized Store reply against the current log, without applying its suffix.
pub async fn require_retained_store_delivery(
    db_log: &DbLog, head: &HeadState, buffers: &Arc<BufferPool>, applied: AppliedLogHead<'_>,
    floor: u64, oldest: Basis, served: Basis, ranges: &[KeyRange],
) -> Result<()> {
    if oldest.position() < floor {
        return Err(store_delivery_expired());
    }
    require_store_closure_ready(head, buffers, ranges, served).await?;
    let check_closures = ranges.iter().any(needs_closure_check);
    let end = db_log.head().await.map_err(db_log_error)?;
    if end < applied.at {
        return Err(log_head_regressed(end, applied.at));
    }
    let verify_seed = applied.record.is_some();
    if end == applied.at && !verify_seed {
        return Ok(());
    }
    let from = if verify_seed { applied.at } else { next(applied.at)? };
    let page = db_log.read(from).await.map_err(db_log_error)?;
    let mut expected = from;
    for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= end) {
        if lsn != expected {
            return Err(db_log_error(DbLogError::Unavailable));
        }
        if verify_seed && lsn == applied.at {
            if !applied.matches(db_log, lsn, &bytes)? {
                return Err(log_record_regressed(applied.at));
            }
        } else {
            // This scan admits no transaction effects. Timed transaction
            // sidecars are verified by replay when it applies the prefix.
            match db_log.decode(lsn, &bytes)?.record {
                Record::Tx { payload, .. } if check_closures => {
                    if let TransactionRecord::Tx(tx) = TransactionRecord::decode(&payload)? {
                        check_unapplied_closures(tx.effects().iter().filter_map(Effect::store_key), ranges)?;
                    }
                }
                Record::StorePurgeFloor { keep_from, .. } | Record::StorePurgeReclaim { keep_from, .. }
                    if oldest.position() < keep_from => return Err(store_delivery_expired()),
                _ => {},
            }
        }
        if lsn == end {
            return Ok(());
        }
        expected = next(lsn)?;
    }
    Err(Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb/follower-unavailable",
        "The assigned follower must catch up before it can confirm the Store floor"))
}

/// The bytes the closure-marker ranges of one Store delivery may prefetch.
const CLOSURE_MARKER_READ_BYTES: u64 = 8 << 20;

/// Refuses while a store closure over `ranges` is still building at `served`, reading the closure markers at `head`.
async fn require_store_closure_ready(head: &HeadState, buffers: &Arc<BufferPool>, ranges: &[KeyRange], served: Basis) -> Result<()> {
    let markers = closure_marker_ranges(ranges, served);
    let keys = markers.iter().map(|marker| ReadKey::Range {
        table: store_table(), lo: marker.start.clone(), hi: marker.end.clone().unwrap_or_default(),
    }).collect();
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: CLOSURE_MARKER_READ_BYTES, l0_files_per_table: u32::MAX })?.admit(0, 0)?;
    let reads = prefetch(head, buffers, &keys, head.cut(), &mut admission).await?;
    StoreView::new(&ClosureMarkerReads::new(&reads, &markers), &head.meta, head.cut(), head.snapshot.lineage_keys())
        .require_store_closure_ready_at(ranges, served)
}

pub fn store_delivery_expired() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::NotFound, "rtdb/cursor-expired",
        "The requested basis precedes the retained store history")
}
