//! Pure verified state-decision steps for `meta/fold_meta.rs`.
//!
//! Covers index range bounds and check verdicts, carried-definition emptiness and
//! index-run propagation, `DefinedWire` variant routing, definition reachability
//! and history windows, own-erase birth gates, ledger-erase reachability,
//! erase-history equality, grouped-constraint sighting modes, census floor max,
//! cap rewrite priority, and register limit exceedance.
//!
//! `verification/verus/w10_ffcv_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a `CountRange` carries neither a lower nor an upper byte bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_lower && !has_upper),
))]
pub fn count_range_unbounded(has_lower: bool, has_upper: bool) -> bool {
    !has_lower && !has_upper
}

/// Validation verdict for `CountRange::check`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CountRangeVerdict {
    Ok,
    InvalidBounds,
    CompoundRange,
    NonByteIndex,
}

/// Classifies whether a `CountRange` is valid against its index definition and byte-key support.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidBounds <==> lower_gt_upper,
        out is Ok <==> (!lower_gt_upper && (unbounded || (!is_compound && uses_byte_keys))),
        out is CompoundRange <==> (!lower_gt_upper && !unbounded && is_compound),
        out is NonByteIndex <==> (!lower_gt_upper && !unbounded && !is_compound && !uses_byte_keys),
))]
pub fn count_range_check_verdict(
    lower_gt_upper: bool,
    unbounded: bool,
    is_compound: bool,
    uses_byte_keys: bool,
) -> CountRangeVerdict {
    if lower_gt_upper {
        CountRangeVerdict::InvalidBounds
    } else if unbounded {
        CountRangeVerdict::Ok
    } else if is_compound {
        CountRangeVerdict::CompoundRange
    } else if !uses_byte_keys {
        CountRangeVerdict::NonByteIndex
    } else {
        CountRangeVerdict::Ok
    }
}

/// Accelerators always need their capped files rewritten first.
/// Unit indexes without accelerators need this priority only after a restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        accelerators ==> out,
        !accelerators ==> (out <==> (restored && units)),
))]
pub(super) fn rewrite_cap_first(accelerators: bool, restored: bool, units: bool) -> bool {
    accelerators || restored && units
}

/// Whether a `Carried` eviction record holds neither index runs nor count epochs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index_since_empty && count_epochs_empty),
))]
pub fn carried_is_empty(index_since_empty: bool, count_epochs_empty: bool) -> bool {
    index_since_empty && count_epochs_empty
}

/// Whether an index run continues from an evicted definition into its successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!prev_dropped && !curr_dropped && same_index),
))]
pub fn defined_carry_index(prev_dropped: bool, curr_dropped: bool, same_index: bool) -> bool {
    !prev_dropped && !curr_dropped && same_index
}

/// Wire encoding variant for `Defined -> DefinedWire`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DefinedWireKind {
    Carrying,
    Timed,
    Untimed,
}

/// Selects the wire representation of a `Defined` entry from its timestamp and carried state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Carrying <==> (has_time && !carried_empty),
        out is Timed <==> (has_time && carried_empty),
        out is Untimed <==> !has_time,
))]
pub fn defined_wire_kind(has_time: bool, carried_empty: bool) -> DefinedWireKind {
    if !has_time {
        DefinedWireKind::Untimed
    } else if !carried_empty {
        DefinedWireKind::Carrying
    } else {
        DefinedWireKind::Timed
    }
}

/// Whether a `Defined` record is reached by a basis on the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && line_reached),
))]
pub fn defined_reached_by(same_db: bool, line_reached: bool) -> bool {
    same_db && line_reached
}

/// Whether a definition at `pos` on `same_db` falls in the half-open window `(after, through]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && after < pos && pos <= through),
))]
pub fn definition_in_window(same_db: bool, after: u64, pos: u64, through: u64) -> bool {
    same_db && after < pos && pos <= through
}

/// Whether a definition at `pos` on `same_db` lies strictly after `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && pos > after),
))]
pub fn definition_strictly_after(same_db: bool, pos: u64, after: u64) -> bool {
    same_db && pos > after
}

/// Whether an erase version `at` belongs to this database's own line strictly after its fork birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at > born),
))]
pub fn erase_after_birth(at: u64, born: u64) -> bool {
    at > born
}

/// Whether a ledger-left erase can take effect at or after `from` (unreflected erases can).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        erase_at matches Some(at) ==> (out <==> at >= from),
        erase_at is None ==> out,
))]
pub fn left_erase_effective(erase_at: Option<u64>, from: u64) -> bool {
    match erase_at {
        Some(at) => at >= from,
        None => true,
    }
}

/// Whether two `DbHead`s share identical database identity, ancestry, and applied lineage erase masks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && same_ancestors && same_masks),
))]
pub fn same_erase_history_check(
    same_db: bool,
    same_ancestors: bool,
    same_masks: bool,
) -> bool {
    same_db && same_ancestors && same_masks
}

/// Whether a reflected erase position `named` falls within the closing's resolved window `(at, last]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        named matches Some(n) ==> (out <==> (at < n && n <= last)),
        named is None ==> !out,
))]
pub fn closing_in_resolved_window(named: Option<u64>, at: u64, last: u64) -> bool {
    match named {
        Some(n) => at < n && n <= last,
        None => false,
    }
}

/// Sighting classification mode for `GroupedCount::sighted`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SightingMode {
    ReadGroup,
    Outside,
    Unread,
}

/// Decides whether `GroupedCount::sighted` can evaluate the group, rule the row outside, or report unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReadGroup <==> !needs_lacks,
        out is Outside <==> (needs_lacks && outside),
        out is Unread <==> (needs_lacks && !outside),
))]
pub fn sighting_decision(needs_lacks: bool, outside: bool) -> SightingMode {
    if !needs_lacks {
        SightingMode::ReadGroup
    } else if outside {
        SightingMode::Outside
    } else {
        SightingMode::Unread
    }
}

/// Least census moment for the next batch: `max(witnessed_lo, moment_time)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        witnessed_lo matches Some(lo) ==> (out >= lo && out >= moment_time && (out == lo || out == moment_time)),
        witnessed_lo is None ==> out == moment_time,
))]
pub fn census_floor_timestamp(witnessed_lo: Option<i64>, moment_time: i64) -> i64 {
    match witnessed_lo {
        Some(lo) => {
            if lo > moment_time {
                lo
            } else {
                moment_time
            }
        }
        None => moment_time,
    }
}

/// Whether a register's entry count strictly exceeds its configured `HeadLimits` cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > limit),
))]
pub fn register_limit_exceeded(count: usize, limit: usize) -> bool {
    count > limit
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn accelerators_have_priority_even_without_a_restore_or_a_unit_index() {
    assert!(rewrite_cap_first(true, false, false));
    assert!(!rewrite_cap_first(false, false, true));
    assert!(!rewrite_cap_first(false, true, false));
    assert!(rewrite_cap_first(false, true, true));
}
