//! A changed answer conflicts at the replay head.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn conflict_at<T>(agrees: bool, head: T) -> Option<T> {
    if agrees { None } else { Some(head) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == conflict_at(agrees, head)))]
pub(super) fn replay_conflict<T>(agrees: bool, head: T) -> Option<T> {
    if agrees { return None; }
    Some(head)
}
