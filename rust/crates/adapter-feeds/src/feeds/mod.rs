#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_order;
mod feed;
pub(crate) use feed::follows;
mod adapter_read;
pub(crate) use adapter_changes::HostedFeed;
pub(crate) use adapter_read::DurableSections;
mod join_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_read_step;
#[cfg(any(test, feature = "test-support"))]
pub use adapter_read::{decode_wire_batch_to_rows, read_typed_columnar_with_zone_map_stats};
mod adapter_changes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_changes_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clear_history;
mod definitions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod line_point;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod noted_erases;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_start;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range_change;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_change;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_commit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_events;
pub mod events {
    //! Feed positions and address-only markers exchanged with the typed read and placed runtimes.
    pub use rtdb_typed_engine::changes::events::{Access, EventPosition, Marker, admits_reader};
}

pub use rtdb_typed_engine::changes::{Coverage, Reach};
pub use feed::{AttachmentProgress, BatchOrder, ChangeGroup, ChangeImages, ChangeKind, ChangeOrder, ChangePage, ChangeRow, ChangeSource, Changes, CHANGE_IMAGE_READ_BYTES, append_change_rows, change_page, cursor_expired, table_dropped, table_images};
pub use adapter_read::{AdapterReadEvidence, AdapterRows, ScanPage, plan_join_order_at, read_definition, read_typed};
pub use definitions::{FeedDefinition, read_feed_definition};
pub(crate) use definitions::read_applied_feed_definition;
pub use adapter_changes::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, PlaceRows, applied_position, end_below_floor, ExpiredRestore, LineClock, MissedRestores, read_adapter_changes, read_adapter_owner_changes, read_adapter_changes_from_floor, read_sealed_registry_window};
pub use page_end::{FeedStop, PageEnd, first_stop, page_end};
pub use adapter_read::{TypedReadOptions, capture_indexed_interest, read_strict_scan_at, read_typed_at, registry_definitions};
pub use join_read::read_join_at;
pub use adapter_changes::{read_adapter_keyed_changes, read_adapter_progress};
pub(crate) use adapter_changes::{readable, valid_slice};
