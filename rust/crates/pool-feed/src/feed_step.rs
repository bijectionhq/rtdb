//! Pure decision and validation steps for pool-feed head classification, page delivery,
//! verifier checks and time-window scanning.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the log says of its own end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HeadShape {
    Hot,
    Cold,
    Closed,
    Lost,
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
    /// Ended by a declared loss.
    Lost,
}

/// Pure classification outcome for a committed head transition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ClassifiedChange {
    Ended,
    Quarantined,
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

/// Classifies a committed head transition. The standing alone says that a database ended. Its log may still be parked or open
/// then. Only a loss shows in both. A closed or lost log of a database that lives is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> match standing {
        StandingTag::Lost => !(head is Lost),
        StandingTag::Ended => head is Lost,
        _ => head is Lost || head is Closed,
    },
    out == Some(ClassifiedChange::Ended) <==> out is Some && (standing is Ended || standing is Lost),
    out == Some(ClassifiedChange::Quarantined) <==> out is Some && standing is Quarantined,
    out == Some(ClassifiedChange::Suspended) <==> out is Some && standing is Suspended,
    out == Some(ClassifiedChange::Resuming) <==> out is Some && standing is Resuming,
    out == Some(ClassifiedChange::Hot) <==> (standing is Serving && head is Hot),
    out == Some(ClassifiedChange::Cold) <==> (standing is Serving && head is Cold),
))]
pub(crate) fn classify_head_step(head: HeadShape, standing: StandingTag) -> Option<ClassifiedChange> {
    let live = match (head, standing) {
        (HeadShape::Lost, StandingTag::Lost) => return Some(ClassifiedChange::Ended),
        (HeadShape::Lost, _) | (_, StandingTag::Lost) => return None,
        (_, StandingTag::Ended) => return Some(ClassifiedChange::Ended),
        (HeadShape::Closed, _) => return None,
        (HeadShape::Hot, _) => ClassifiedChange::Hot,
        (HeadShape::Cold, _) => ClassifiedChange::Cold,
    };
    Some(match standing {
        StandingTag::Quarantined => ClassifiedChange::Quarantined,
        StandingTag::Suspended => ClassifiedChange::Suspended,
        StandingTag::Resuming => ClassifiedChange::Resuming,
        StandingTag::Serving | StandingTag::Ended | StandingTag::Lost => live,
    })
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

/// Whether a polled page must be delivered (`tells`) and whether the follower is caught up (`caught_up`). `stale` says that
/// the subscriber needs the page's position even without a change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.tells <==> (!changes_empty || stale),
    out.caught_up <==> (changes_empty && caught_up_end),
))]
pub(crate) fn page_disposition(
    changes_empty: bool,
    caught_up_end: bool,
    stale: bool,
) -> PageDisposition {
    PageDisposition {
        tells: !changes_empty || stale,
        caught_up: changes_empty && caught_up_end,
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

/// Whether a segment genesis is authenticated and lies within the verifier's cell and pool scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (authenticated && same_cell && same_pool)))]
pub(crate) fn genesis_scope_valid(authenticated: bool, same_cell: bool, same_pool: bool) -> bool {
    authenticated && same_cell && same_pool
}

/// Whether the end that a closing seal gave a sealed head keeps the cut and the proof of that head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_cut && same_proof)))]
pub(crate) fn sealed_end_matches(same_cut: bool, same_proof: bool) -> bool {
    same_cut && same_proof
}

/// Whether the first segment of a log opens on the birth that the sealed head before it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (at_birth && same_digest)))]
pub(crate) fn birth_predecessor_matches(at_birth: bool, same_digest: bool) -> bool {
    at_birth && same_digest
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
