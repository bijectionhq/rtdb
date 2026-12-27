//! Typed feed contracts and passive operations on admitted events.

pub use rtdb_typed_model::changes::{
    BeforeImages, CHANGE_WINDOW, ChangeAction, ChangeCursor, ChangeGroup, ChangeLimits, ChangeReceipt,
    ChangeTransition, Changes, CursorPinLapsing, EdgeSide, EditKeeps, EditSeen, EraseMarks, EraseNotice,
    EraseSpan, ErasedEdit, ErasedRow, ExpiredFeed, FeedEnd, FeedWindow, HeldFeed, HistoryWindow, Keep,
    KeyedSelection, LastRestore, LeftOut, LossReason, LostHistory, MAX_BYTES, MAX_ERASE_SPANS, MAX_EVENTS,
    PinnedChanges, PriorImage, PutOrigin, RangeCompleteness, Reader, ReceiptedChange, Remains, RemovalSeen,
    Replaced, RowChange, ScannedVersions, Selected, ValidTimeIndex, WhyEnded, WindowEdge, WriterChangeCursor,
    admits_series_event, change_before_images, changes_step, delivery, edit_keeps, erase_notice, erase_reader,
    examined, expired, expired_by_version, feed_end, feed_window, floor_after, group_limit, keep, may_hold_erased,
    names_series, owed, page, prior_images, purge_series_event, range_completeness, reaches_table, read_erased,
    reads_erased_row, reads_erased_sample, retain_latest_rows, scoped_number, series_event_bytes, series_label,
    span, surviving_slices, transition_binding, transition_columns, transition_image, visible_history_len,
    window_closure, window_edges, window_step, within,
};

/// Limits and refusals for assembling a page across sources.
pub mod assembly {
    pub use rtdb_typed_engine::changes::assembly::{ASSEMBLY_BYTES, ASSEMBLY_ITEMS, Refused};
    pub use rtdb_typed_model::changes::assembly::{DeliveryPosition, ceiling, intersect_source};
}

/// Combine overlapping selections within a whole commit.
pub mod whole {
    pub use rtdb_typed_engine::changes::whole::coalesce;
}
