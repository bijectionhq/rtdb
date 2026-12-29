//! Pure decision steps for pool-feed head classification and page delivery.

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
