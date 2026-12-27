use rtdb_log::DatabaseLog;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::Tombstone};
use rtdb_value::error::Result;

/// Completes existing key tombstones, retires the exact extents opened by the checked dropped ending, and asks the keepers
/// of this node's pool again for the bytes they still owe.
pub(super) async fn retire(
    records: &CollectionRecords<'_>, log: &DatabaseLog, ending: &Tombstone,
) -> Result<()> {
    records.reconcile_segment_drops(log).await?;
    // A drop names no successor. Forks of the dropped database read its patches and never its log, so none of them delays this.
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    let children = records.settled_children(log.database(), &head).await?;
    records.retire_terminal_segments(log, ending, &children).await?;
    // The disposal ends only once the keepers owe nothing, so it asks them itself and does not wait for the pool's pass.
    records.settle_database_releases(log).await?;
    Ok(())
}
