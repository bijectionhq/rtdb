use rtdb_log::RtdbLog;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::Tombstone};
use rtdb_value::error::Result;
use uuid::Uuid;

/// Gives up the log of the dropped `database` and takes it as far as it goes now. Answers whether nothing of it is left. A pass
/// without the log only learns how far others came.
pub async fn retire(
    records: &CollectionRecords<'_>, log: Option<&dyn RtdbLog>, database: Uuid, ending: &Tombstone,
) -> Result<bool> {
    if records.log_retirement(database).await?.is_gone() { return Ok(true); }
    let Some(log) = log else { return Ok(false) };
    Ok(records.retire_dropped_log(log, ending).await?.is_gone())
}
