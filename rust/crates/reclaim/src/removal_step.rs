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
