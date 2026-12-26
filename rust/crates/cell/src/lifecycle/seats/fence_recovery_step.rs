//! Exclusive ledger cursors and one-element lookahead for a recovery page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Action {
    Skip,
    Emit,
    More,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn following(id: u128) -> Option<u128> {
    if id == u128::MAX { None } else { Some((id + 1) as u128) }
}

pub open spec fn start(after: Option<u128>) -> Option<u128> {
    match after { Some(id) => following(id), None => Some(0) }
}

pub open spec fn includes(first: Option<u128>, id: u128) -> bool {
    first matches Some(low) && low <= id
}

pub(crate) open spec fn action(first: Option<u128>, id: u128, used: usize, limit: usize) -> Action {
    if !includes(first, id) { Action::Skip }
    else if used < limit { Action::Emit }
    else { Action::More }
}

pub open spec fn continuation(used: usize, more: bool) -> Option<usize> {
    if more && used > 0 { Some((used - 1) as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == following(id),
))]
pub(crate) fn successor(id: u128) -> Option<u128> {
    if id == u128::MAX { None } else { Some(id + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == start(after),
))]
pub(crate) fn lower_bound(after: Option<u128>) -> Option<u128> {
    match after {
        Some(id) => successor(id),
        None => Some(0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == includes(first, id),
))]
pub(crate) fn in_range(first: Option<u128>, id: u128) -> bool {
    match first {
        Some(low) => id >= low,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> used < limit,
))]
pub(crate) fn has_room(used: usize, limit: usize) -> bool {
    used < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == action(first, id, used, limit),
))]
pub(crate) fn page_action(first: Option<u128>, id: u128, used: usize, limit: usize) -> Action {
    if !in_range(first, id) { Action::Skip }
    else if has_room(used, limit) { Action::Emit }
    else { Action::More }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (used > 0 && more),
))]
pub(crate) fn can_resume(used: usize, more: bool) -> bool {
    more && used != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used > 0,
    ensures out + 1 == used,
))]
pub(crate) fn last_index(used: usize) -> usize {
    used - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == continuation(used, more),
))]
pub(crate) fn resume_index(used: usize, more: bool) -> Option<usize> {
    if can_resume(used, more) { Some(last_index(used)) } else { None }
}
