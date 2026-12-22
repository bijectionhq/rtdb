use rtdb_log::DatabaseLog;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::Tombstone};
use rtdb_value::error::Result;

/// Completes existing key tombstones, retires the exact extents opened by the checked dropped ending, and asks the keepers
/// of this node's pool again for the bytes they still owe.
pub(super) async fn retire(
    records: &CollectionRecords<'_>, log: &DatabaseLog, ending: &Tombstone,
) -> Result<bool> {
    records.reconcile_segment_drops(log).await?;
    let empty = records.retire_terminal_segments(log, ending).await?;
    // The disposal ends only once the keepers owe nothing, so it asks them itself and does not wait for the pool's pass.
    records.settle_database_releases(log).await?;
    Ok(empty)
}
