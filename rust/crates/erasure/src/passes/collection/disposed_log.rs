use rtdb_log::DatabaseLog;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::Tombstone};
use rtdb_value::error::Result;

/// Completes existing key tombstones and retires the exact extents opened by the checked dropped ending.
pub(super) async fn retire(
    records: &CollectionRecords<'_>, log: &DatabaseLog, ending: &Tombstone,
) -> Result<bool> {
    records.reconcile_segment_drops(log).await?;
    records.retire_terminal_segments(log, ending).await
}
