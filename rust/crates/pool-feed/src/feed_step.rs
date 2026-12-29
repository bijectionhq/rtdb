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
    Cold(u64),
    Closed,
    Lost,
}

/// Pure tag for projected database standing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StandingTag<E> {
    Serving,
    Suspended,
    Resuming,
    Quarantined,
    Ended(E),
    /// Ended by a declared loss.
    Lost(E),
}

/// Pure classification outcome for a committed head transition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ClassifiedChange<E> {
    Ended(E),
    Quarantined,
    Suspended,
    Resuming,
    Hot,
    Cold(u64),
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
    out == match standing {
        StandingTag::Lost(end) => if head is Lost { Some(ClassifiedChange::Ended(end)) } else { None },
        StandingTag::Ended(end) => if head is Lost { None } else { Some(ClassifiedChange::Ended(end)) },
        StandingTag::Serving => match head {
            HeadShape::Hot => Some(ClassifiedChange::Hot),
            HeadShape::Cold(through) => Some(ClassifiedChange::Cold(through)),
            HeadShape::Closed | HeadShape::Lost => None,
        },
        StandingTag::Suspended => if head is Closed || head is Lost { None } else { Some(ClassifiedChange::Suspended) },
        StandingTag::Resuming => if head is Closed || head is Lost { None } else { Some(ClassifiedChange::Resuming) },
        StandingTag::Quarantined => if head is Closed || head is Lost { None } else { Some(ClassifiedChange::Quarantined) },
    },
))]
pub(crate) fn classify_head_step<E>(head: HeadShape, standing: StandingTag<E>) -> Option<ClassifiedChange<E>> {
    match (head, standing) {
        (HeadShape::Lost, StandingTag::Lost(end)) => Some(ClassifiedChange::Ended(end)),
        (HeadShape::Lost, _) | (_, StandingTag::Lost(_)) => None,
        (_, StandingTag::Ended(end)) => Some(ClassifiedChange::Ended(end)),
        (HeadShape::Closed, _) => None,
        (_, StandingTag::Quarantined) => Some(ClassifiedChange::Quarantined),
        (_, StandingTag::Suspended) => Some(ClassifiedChange::Suspended),
        (_, StandingTag::Resuming) => Some(ClassifiedChange::Resuming),
        (HeadShape::Hot, StandingTag::Serving) => Some(ClassifiedChange::Hot),
        (HeadShape::Cold(through), StandingTag::Serving) => Some(ClassifiedChange::Cold(through)),
    }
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
