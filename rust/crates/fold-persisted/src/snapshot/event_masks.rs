use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_core::erasure::{LineageErasures, Slot};
use rtdb_value::id::TableRef;

/// Applies lineage erasure masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    if matches!(event.operation, StoredOperation::Erase) { return false; }
    masks.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time)
}

/// A decoded event as the lineage's erasure masks leave it: `None` where an erase of its entity hides it, and a
/// payload-free delete over its own valid-time slice where an erase by unit named it exactly, so that what it overlaid
/// stays overlaid. Erase markers are kept.
pub fn masked_stored_event(masks: &LineageErasures, table: &TableRef, event: StoredEvent) -> Option<StoredEvent> {
    if matches!(event.operation, StoredOperation::Erase) { return Some(event); }
    match masks.slot(table, event.iid, event.system_from, event.header().ordinal()) {
        None => Some(event),
        Some(Slot::Tombstone) => Some(StoredEvent { operation: StoredOperation::Delete, ..event }),
        Some(Slot::Erased) => None,
    }
}
