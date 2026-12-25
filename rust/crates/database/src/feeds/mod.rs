#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod batch_order;
mod feed;
mod adapter_read;
#[cfg(any(test, feature = "test-support"))]
pub use adapter_read::engine_equivalence;
mod adapter_changes;
mod clear_history;
mod definitions;
mod line_point;
mod noted_erases;
mod opening;
mod page_end;
mod page_span;
mod page_start;
mod range_change;
mod row_change;
mod row_commit;
mod window_events;
pub mod events {
    //! Feed positions and address-only markers exchanged with the typed read and placed runtimes.
    pub use rtdb_typed::changes::events::{Access, EventPosition, Marker, admits_reader};
}
mod follower_read;

pub use rtdb_typed::changes::{Coverage, Reach};
pub use feed::{BatchOrder, ChangeGroup, ChangeImages, ChangeKind, ChangeOrder, ChangePage, ChangeRow, ChangeSource, Changes, CHANGE_IMAGE_READ_BYTES, append_change_rows, change_page, cursor_expired, table_dropped, table_images};
pub use adapter_read::{AdapterReadDelivery, AdapterReadEvidence, AdapterReadGrant, AdapterRows, ScanPage, plan_join_order_at, read_definition, read_typed};
pub use definitions::{FeedDefinition, read_feed_definition};
pub(crate) use definitions::read_applied_feed_definition;
pub use adapter_changes::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, PlaceRows, applied_position, end_below_floor, ExpiredRestore, LineClock, MissedRestores, read_adapter_changes, read_adapter_owner_changes, read_adapter_changes_from_floor, read_sealed_registry_window};
pub use adapter_changes::{KeyedOwnerPage, KeyedOwnerReceipt, KeyedOwnerWindow, read_keyed_lane_owner_page, read_keyed_owner_touches};
pub use page_end::{FeedStop, PageEnd, first_stop, page_end};
pub use follower_read::MultiFollowerProgress;
pub(crate) use adapter_read::{TypedReadOptions, capture_indexed_interest, read_strict_scan_at, read_typed_at, registry_definitions};
pub(crate) use adapter_read::{SubjectPart, family_subject_rows};
pub(crate) use adapter_changes::{read_adapter_keyed_changes, read_adapter_progress, readable, valid_slice};
