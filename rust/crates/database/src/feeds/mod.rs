mod feed;
mod merged;
mod adapter_read;
mod adapter_changes;
pub mod events {
    //! Feed positions and address-only markers exchanged with the typed read and placed runtimes.
    pub use rtdb_typed::changes::events::{Access, EventPosition, Marker, admits_reader};
}
pub mod retained_changes;
mod follower_read;

pub use feed::{ChangeGroup, ChangeImages, ChangeKind, ChangeOrder, ChangePage, ChangeRow, ChangeSource, Changes, CHANGE_IMAGE_READ_BYTES, append_change_rows, change_page};
pub use merged::{StreamFeed, merge_by_version, merged_change_page, owned_window};
pub use adapter_read::{AdapterReadDelivery, AdapterReadEvidence, AdapterReadGrant, AdapterRows, ScanPage, read_definition, read_typed};
pub use adapter_changes::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, ExpiredRestore, LineClock, OwnerFeed, read_adapter_changes, read_adapter_changes_merged, read_adapter_owner_changes, read_adapter_changes_from_floor, read_sealed_registry_window};
pub use adapter_changes::{KeyedOwnerPage, KeyedOwnerReceipt, KeyedOwnerWindow, read_keyed_lane_owner_page, read_keyed_owner_touches};
pub use follower_read::MultiFollowerProgress;
pub(crate) use adapter_read::{certificate_bindings, ScopedRegistry, capture_indexed_interest, read_strict_scan_at, read_typed_at, registry_definitions};
pub(crate) use adapter_read::{SubjectPart, family_subject_rows};
pub(crate) use adapter_changes::{read_adapter_keyed_changes, read_adapter_progress};

/// Paces the next attempt to certify a placed change page.
pub async fn wait_for_certificate_retry(clock: &dyn rtdb_effects::Monotonic) {
    clock.sleep(rtdb_shard::MARK_BACKSTOP).await;
}
