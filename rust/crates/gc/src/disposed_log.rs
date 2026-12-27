use rtdb_log::DatabaseLog;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::Tombstone};
use rtdb_value::error::Result;
use uuid::Uuid;

/// Gives up the log of the dropped `database` and takes it as far as it goes now. Answers whether nothing of it is left. A pass
/// without the log only learns how far others came.
pub async fn retire(
    records: &CollectionRecords<'_>, log: Option<&DatabaseLog>, database: Uuid, ending: &Tombstone,
) -> Result<bool> {
    if records.log_retirement(database).await?.is_gone() { return Ok(true); }
    let Some(log) = log else { return Ok(false) };
    // A drop names no successor. Forks of the dropped database read its patches and never its log, so none of them delays this.
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    let children = records.settled_children(database, &head).await?;
    Ok(records.retire_dropped_log(log, ending, &children).await?.is_gone())
}
