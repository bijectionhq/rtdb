use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_value::id::TableRef;

/// Applies lineage erasure masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    if matches!(event.operation, StoredOperation::Erase) { return false; }
    masks.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time)
}
