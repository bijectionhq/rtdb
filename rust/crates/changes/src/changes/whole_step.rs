//! What a window of whole commits takes, keeps and sheds.
//!
//! `verification/verus/w27_c07_steps` mounts this file and `rust/crates/read` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::changes::delivery::would_truncate;

#[cfg(verus_keep_ghost)]
verus! {
/// The last group held lies past what every source covers.
pub open spec fn beyond(last: Option<u64>, through: u64) -> bool {
    match last { Some(at) => at > through, None => false }
}

/// A commit within the shared coverage and before the first group that was left for another page.
pub open spec fn admitted(at: u64, through: u64, omitted: Option<u64>) -> bool {
    at <= through && match omitted { Some(stop) => at < stop, None => true }
}

pub open spec fn before_last(kept: usize) -> int {
    if kept == 0 { 0 } else { kept - 1 }
}

/// The groups before the last one fill the page, or a group that is not the only one passes the byte target.
pub open spec fn overfull(kept: usize, limit: usize, bytes: u128, target: u128) -> bool {
    before_last(kept) >= limit || (kept > 1 && bytes > target)
}

pub open spec fn last_or(last: Option<u64>, through: u64) -> u64 {
    match last { Some(at) => at, None => through }
}

} // verus!

/// Whether a shorter coverage cuts the last group held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == beyond(last, through)))]
pub(super) fn is_cut(last: Option<u64>, through: u64) -> bool {
    match last {
        Some(at) => at > through,
        None => false,
    }
}

/// Whether a piece of the commit at `at` can still be part of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(at, through, omitted)))]
pub(super) fn admits(at: u64, through: u64, omitted: Option<u64>) -> bool {
    let open = match omitted {
        Some(stop) => at < stop,
        None => true,
    };
    at <= through && open
}

/// Whether the last group held has to be left for another page. The bytes alone never shed the only group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == overfull(kept, limit, bytes, target)))]
pub(super) fn sheds(kept: usize, limit: usize, bytes: u128, target: u128) -> bool {
    let before = if kept == 0 { 0 } else { kept - 1 };
    would_truncate(before, limit) || (kept > 1 && bytes > target)
}

/// The shared coverage. An opening ceiling that no source confirmed is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> contributed,
    out matches Some(end) ==> end == through,
))]
pub(super) fn covered(contributed: bool, through: u64) -> Option<u64> {
    if contributed { Some(through) } else { None }
}

/// The last commit that the page shows, or its coverage if it shows none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == last_or(last, through)))]
pub(super) fn last_shown(last: Option<u64>, through: u64) -> u64 {
    match last {
        Some(at) => at,
        None => through,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (equal && !claimed)))]
pub(super) fn may_claim(equal: bool, claimed: bool) -> bool {
    equal && !claimed
}
