//! Ledger search order, replay depth and the bounded parent walk.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn continue_search(found: bool) -> bool { !found }
pub open spec fn above(remaining: u32) -> Option<u32> {
    if remaining == 0 { None } else { Some((remaining - 1) as u32) }
}
pub open spec fn inherited(owner: u128, ledger: u128) -> bool { owner != ledger }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == continue_search(found_local),
))]
pub(crate) fn search_ancestors(found_local: bool) -> bool {
    !found_local
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !continue_search(found),
))]
pub(crate) fn stop_at_ledger(found: bool) -> bool {
    found
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> born_of,
))]
pub(crate) fn needs_replay_root(born_of: bool) -> bool {
    born_of
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match damage { Some(error) => Err(error), None => Ok(0u32) },
))]
pub(crate) fn missing_depth<E>(damage: Option<E>) -> Result<u32, E> {
    match damage { Some(error) => Err(error), None => Ok(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match root {
        Some(depth) => depth,
        None => match damage { Some(error) => Err(error), None => Ok(0u32) },
    },
))]
pub(crate) fn replay_depth<E>(root: Option<Result<u32, E>>, damage: Option<E>) -> Result<u32, E> {
    match root {
        Some(depth) => depth,
        None => missing_depth(damage),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == above(remaining),
))]
pub(crate) fn parent_budget(remaining: u32) -> Option<u32> {
    if remaining == 0 { None } else { Some(remaining - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ancestors > 0,
))]
pub(crate) fn expand_chain(ancestors: usize) -> bool {
    ancestors != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == inherited(owner, ledger),
))]
pub(crate) fn other_ledger(owner: u128, ledger: u128) -> bool {
    ledger != owner
}
