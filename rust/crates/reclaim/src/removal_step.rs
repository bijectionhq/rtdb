//! Retirement, streaming walk and claim evidence presented to the removal kernel.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn pending(held: Option<bool>) -> bool { held == Some(true) }

pub open spec fn covered(known: bool, unsettled: bool, walked: bool) -> bool {
    known && (walked || unsettled)
}

pub open spec fn reader<R>(walk: Option<Option<R>>) -> Option<R> {
    match walk { None => None, Some(answer) => answer }
}

pub open spec fn holds(ordered_release: Option<bool>) -> bool {
    ordered_release != Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pending(held_before),
))]
pub(crate) fn retirement_pending(held_before: Option<bool>) -> bool {
    match held_before { Some(held) => held, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covered(known, unsettled, walked),
))]
pub(crate) fn walk_coverage(known: bool, unsettled: bool, walked: bool) -> bool {
    known && (unsettled || walked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reader(walk),
))]
pub(crate) fn walk_reader<R>(walk: Option<Option<R>>) -> Option<R> {
    match walk { Some(found) => found, None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (all_collectable != Some(false)),
))]
pub(crate) fn claims_released(all_collectable: Option<bool>) -> bool {
    match all_collectable { None => true, Some(all) => all }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> holds(ordered_release),
))]
pub(crate) fn live_claim(ordered_release: Option<bool>) -> bool {
    match ordered_release { None => true, Some(released) => !released }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !alone,
))]
pub(crate) fn swap_claimed(alone: bool) -> bool {
    !alone
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !retired,
))]
pub(crate) fn erase_unsettled(retired: bool) -> bool {
    !retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !completed,
))]
pub(crate) fn birth_unsettled(completed: bool) -> bool {
    !completed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ordered || all == Some(false)),
))]
pub(crate) fn ordered_claim(ordered: bool, all: Option<bool>) -> bool {
    let release = if ordered { Some(claims_released(all)) } else { None };
    live_claim(release)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if edge || birth { coordinate } else { None },
))]
pub(crate) fn lineage_pin<T>(coordinate: Option<T>, edge: bool, birth: bool) -> Option<T> {
    if birth || edge { coordinate } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!claimed && ordered),
))]
pub(crate) fn probe_claim(claimed: bool, ordered: bool) -> bool {
    claimed || !ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (damaged <= position && published == Some(true)),
))]
pub(crate) fn eligible_bound(position: u64, damaged: u64, published: Option<bool>) -> bool {
    position >= damaged && matches!(published, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (listed && !lapsed),
))]
pub(crate) fn erase_active(lapsed: bool, listed: bool) -> bool {
    !lapsed && listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fence {
        Some(limit) => if epoch != 0 && limit > registered { limit } else { registered },
        None => registered,
    },
))]
pub(crate) fn writer_bound(epoch: u64, registered: u64, fence: Option<u64>) -> u64 {
    match fence {
        Some(limit) if epoch != 0 && limit > registered => limit,
        Some(_) | None => registered,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if required { date } else { Some(base) },
))]
pub(crate) fn walk_date<T>(required: bool, date: Option<T>, base: T) -> Option<T> {
    if required { date } else { Some(base) }
}
