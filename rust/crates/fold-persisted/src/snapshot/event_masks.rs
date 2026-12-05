use rtdb_format::{custody_group, data::{StoredEvent, StoredOperation}};
use rtdb_fold_core::erase_mask::LineageErasures;
use rtdb_value::id::TableRef;

/// Applies lineage and custody masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    if matches!(event.operation, StoredOperation::Erase) { return false; }
    let groups = masks.revoked_groups();
    masks.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time)
        || !groups.is_empty() && custody_group(event).is_some_and(|group| groups.contains(&group))
}
