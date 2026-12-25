//! Pure decision and validation steps for pool-feed head classification, successor expansion,
//! verifier checks and time-window scanning.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure shape tag for a committed database head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeadShape {
    Hot,
    Cold,
    End,
}

/// Pure tag for projected database standing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StandingTag {
    Serving,
    Suspended,
    Resuming,
    Quarantined,
    Ended,
}

/// Pure classification outcome for a committed head transition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ClassifiedChange {
    Ended,
    Quarantined,
    RowDue,
    Suspended,
    Resuming,
    Hot,
    Cold,
}

/// Delivery and catch-up disposition of a polled feed page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PageDisposition {
    pub tells: bool,
    pub caught_up: bool,
}

/// Classifies a committed head transition. Refuses any disagreement on whether the head ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> ((standing is Ended) != (head is End)),
    out == Some(ClassifiedChange::Ended) <==> (standing is Ended && head is End),
    out == Some(ClassifiedChange::Quarantined) <==> (standing is Quarantined && !(head is End)),
    out == Some(ClassifiedChange::RowDue) <==> (!(standing is Ended) && !(standing is Quarantined) && !(head is End) && row_due),
    out == Some(ClassifiedChange::Suspended) <==> (standing is Suspended && !(head is End) && !row_due),
    out == Some(ClassifiedChange::Resuming) <==> (standing is Resuming && !(head is End) && !row_due),
    out == Some(ClassifiedChange::Hot) <==> (standing is Serving && head is Hot && !row_due),
    out == Some(ClassifiedChange::Cold) <==> (standing is Serving && head is Cold && !row_due),
))]
pub(crate) fn classify_head_step(
    head: HeadShape,
    standing: StandingTag,
    row_due: bool,
) -> Option<ClassifiedChange> {
    match standing {
        StandingTag::Ended => match head {
            HeadShape::End => Some(ClassifiedChange::Ended),
            HeadShape::Hot | HeadShape::Cold => None,
        },
        StandingTag::Quarantined => match head {
            HeadShape::End => None,
            HeadShape::Hot | HeadShape::Cold => Some(ClassifiedChange::Quarantined),
        },
        StandingTag::Suspended => match head {
            HeadShape::End => None,
            HeadShape::Hot | HeadShape::Cold => Some(if row_due { ClassifiedChange::RowDue } else { ClassifiedChange::Suspended }),
        },
        StandingTag::Resuming => match head {
            HeadShape::End => None,
            HeadShape::Hot | HeadShape::Cold => Some(if row_due { ClassifiedChange::RowDue } else { ClassifiedChange::Resuming }),
        },
        StandingTag::Serving => match head {
            HeadShape::End => None,
            HeadShape::Hot => Some(if row_due { ClassifiedChange::RowDue } else { ClassifiedChange::Hot }),
            HeadShape::Cold => Some(if row_due { ClassifiedChange::RowDue } else { ClassifiedChange::Cold }),
        },
    }
}

/// Whether a terminal Successors page supplies one start cursor per successor range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ranges_len == start_cursors_len))]
pub(crate) fn successors_header_valid(ranges_len: usize, start_cursors_len: usize) -> bool {
    ranges_len == start_cursors_len
}

/// Whether a successor range entry agrees with its paired start cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_range_id && same_start_cursor)))]
pub(crate) fn successor_entry_valid(same_range_id: bool, same_start_cursor: bool) -> bool {
    same_range_id && same_start_cursor
}

/// Exponential backoff shift capped at 16 (`2^16`), zero-safe for any refusal count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= 16,
    refusals == 0 ==> out == 0,
    refusals > 0 ==> out == if refusals - 1 < 16 { (refusals - 1) as u32 } else { 16u32 },
))]
pub(crate) fn backoff_shift(refusals: u32) -> u32 {
    if refusals == 0 {
        0
    } else if refusals - 1 < 16 {
        refusals - 1
    } else {
        16
    }
}

/// Whether a polled page must be delivered (`tells`) and whether the follower is caught up (`caught_up`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.tells <==> (!changes_empty || is_reset || horizon_advanced),
    out.caught_up <==> ((changes_empty && caught_up_end) || is_reset),
))]
pub(crate) fn page_disposition(
    changes_empty: bool,
    caught_up_end: bool,
    is_reset: bool,
    horizon_advanced: bool,
) -> PageDisposition {
    PageDisposition {
        tells: !changes_empty || is_reset || horizon_advanced,
        caught_up: (changes_empty && caught_up_end) || is_reset,
    }
}

/// Whether an observed head belongs to the requested database and pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_db && same_pool)))]
pub(crate) fn head_binding_matches(same_db: bool, same_pool: bool) -> bool {
    same_db && same_pool
}

/// Whether a hot head's segment genesis matches its database, segment id and writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_db && same_segment && same_writer)))]
pub(crate) fn hot_genesis_matches(same_db: bool, same_segment: bool, same_writer: bool) -> bool {
    same_db && same_segment && same_writer
}

/// Whether a segment genesis is well-formed and lies within the verifier's cell and pool scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (well_formed && same_cell && same_pool)))]
pub(crate) fn genesis_scope_valid(well_formed: bool, same_cell: bool, same_pool: bool) -> bool {
    well_formed && same_cell && same_pool
}

/// Whether a segment predecessor's fence, optional seal and optional checkpoint all verify.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (fenced && seal_ok && checkpoint_ok)))]
pub(crate) fn segment_predecessor_continues(fenced: bool, seal_ok: bool, checkpoint_ok: bool) -> bool {
    fenced && seal_ok && checkpoint_ok
}

/// Whether a split end preserves every field of the preceding cold image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_end && same_root && same_chain && same_basis && same_masking),
))]
pub(crate) fn cold_split_matches(
    same_end: bool,
    same_root: bool,
    same_chain: bool,
    same_basis: bool,
    same_masking: bool,
) -> bool {
    same_end && same_root && same_chain && same_basis && same_masking
}

/// Whether a hot genesis root predecessor matches the preceding cold image's digest, cut, chain and basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_digest && same_cut && same_chain && same_basis),
))]
pub(crate) fn cold_root_predecessor_matches(
    same_digest: bool,
    same_cut: bool,
    same_chain: bool,
    same_basis: bool,
) -> bool {
    same_digest && same_cut && same_chain && same_basis
}

/// Whether a seal notification for a non-matching segment is a duplicate rather than a future wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (is_lost_end || recorded_ge_seal)))]
pub(crate) fn non_hot_seal_is_duplicate(is_lost_end: bool, recorded_ge_seal: bool) -> bool {
    is_lost_end || recorded_ge_seal
}

/// Computes the next backward scan window `(from, count)` of at most 32 records in `(floor, through]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((from, count)) ==> (through > floor && floor < from && from <= through
        && 1 <= count && count <= 32 && count as int == (through - from + 1) as int),
    out is None <==> through <= floor,
))]
pub(crate) fn time_at_window(floor: u64, through: u64) -> Option<(u64, usize)> {
    if through <= floor {
        return None;
    }
    let low = if through > 31 { through - 31 } else { 0 };
    let from = if floor + 1 > low { floor + 1 } else { low };
    Some((from, (through - from + 1) as usize))
}

/// Whether a segment page returned the exact requested window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (page_from == expected_from && records_len == expected_count),
))]
pub(crate) fn time_at_page_exact(
    page_from: u64,
    expected_from: u64,
    records_len: usize,
    expected_count: usize,
) -> bool {
    page_from == expected_from && records_len == expected_count
}
