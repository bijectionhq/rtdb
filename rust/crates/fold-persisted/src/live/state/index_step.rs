//! Pure verified state-decision, row-accounting, and history-cache steps for `live/state/index.rs`.
//!
//! Covers checked segment row merges/removals, saturating row/byte aggregation,
//! batch-history capacity and range-start computation, segment section completeness,
//! schema-only table filtering, erasure-mask skip/hidden predicates, and crossing-hint defaults.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Checked sum of row counts when merging or applying into a live segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == older as int + newer as int,
        out is None ==> older as int + newer as int > u64::MAX as int,
))]
pub fn merged_row_count(older: u64, newer: u64) -> Option<u64> {
    older.checked_add(newer)
}

/// Checked difference of row counts when removing a table's rows from a live segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rem) ==> rem as int == total as int - gone as int && gone <= total,
        out is None ==> gone > total,
))]
pub fn remaining_row_count(total: u64, gone: u64) -> Option<u64> {
    total.checked_sub(gone)
}

/// Saturating `u64` accumulation for live row counts and retained memory byte totals.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (acc as int + delta as int <= u64::MAX as int)
            ==> out as int == acc as int + delta as int,
        (acc as int + delta as int > u64::MAX as int)
            ==> out == u64::MAX,
))]
pub fn saturating_add_u64(acc: u64, delta: u64) -> u64 {
    if delta <= u64::MAX - acc {
        acc + delta
    } else {
        u64::MAX
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TableMask {
    Rewrite,
    CheckDeletes,
    Skip,
}

/// Only inspect the batches for delete evidence when the schema and direct masks leave the answer open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Rewrite <==> (direct || unit_column),
    out is CheckDeletes <==> (!direct && !unit_column && closed),
    out is Skip <==> (!direct && !unit_column && !closed),
))]
pub(super) fn table_mask_step(direct: bool, unit_column: bool, closed: bool) -> TableMask {
    if direct || unit_column {
        TableMask::Rewrite
    } else if closed {
        TableMask::CheckDeletes
    } else {
        TableMask::Skip
    }
}

/// A local tombstone hides the signed entry even without a lineage slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!hidden && !tombstoned),
))]
pub(super) fn section_version_hidden(hidden: bool, tombstoned: bool) -> bool {
    hidden || tombstoned
}

/// Whether `BatchHistory` has reached its resident range limit and must evict before inserting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == limit),
))]
pub fn history_at_capacity(len: usize, limit: usize) -> bool {
    len == limit
}

/// Start position of a remembered batch-history range: the predecessor row's position if present, else `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row_at matches Some(at) ==> out == at,
        row_at is None ==> out == through,
))]
pub fn history_entry_start(through: u64, row_at: Option<u64>) -> u64 {
    match row_at {
        Some(at) => at,
        None => through,
    }
}

/// Whether a live segment carries a complete head section for a requested key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (present && complete),
))]
pub fn section_is_complete(present: bool, complete: bool) -> bool {
    present && complete
}

/// Whether a live table in a segment contains at least one row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row_count > 0u32),
))]
pub fn segment_holds_rows(row_count: u32) -> bool {
    row_count > 0
}

/// Whether a live table entry carries only schema declarations (`row_count == 0` and non-empty declarations).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row_count == 0u32 && !declared_empty),
))]
pub fn schema_only_table(row_count: u32, declared_empty: bool) -> bool {
    row_count == 0 && !declared_empty
}

/// Whether an active segment's index section needs rewriting during `apply_group`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_delta || complete != held),
))]
pub fn section_update_needed(has_delta: bool, complete: bool, held: bool) -> bool {
    has_delta || complete != held
}

/// Whether the active segment holds applied transactions and should be pushed onto `sealed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> has_span,
))]
pub fn can_seal_active(has_span: bool) -> bool {
    has_span
}

/// Whether the active segment (last element of `stays`) is dropped by a leaving cut (`Some(false)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last_stays matches Some(false)),
))]
pub fn active_segment_clears(last_stays: Option<bool>) -> bool {
    match last_stays {
        Some(false) => true,
        _ => false,
    }
}

/// Resolves the batch-history crossing hint, defaulting to version `1` before any crossing is recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        crossing matches Some(v) ==> out == v,
        crossing is None ==> out == 1u64,
))]
pub fn default_crossing_hint(crossing: Option<u64>) -> u64 {
    match crossing {
        Some(v) => v,
        None => 1,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        after >= before ==> out == total,
        after < before && before - after <= total ==> out as int == total - (before - after),
        after < before && before - after > total ==> out == 0,
))]
pub(super) fn filtered_rows(total: u64, before: u64, after: u64) -> u64 {
    total.saturating_sub(before.saturating_sub(after))
}
