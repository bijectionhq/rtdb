//! The first version from which every commit of a line signed the addresses of its rows.
//!
//! A reader that lists changes by their signed addresses sees nothing of a commit that signed none. A line holds such
//! commits before its writer began to sign, and below the cut that a fork inherits. So a history keeps the first version
//! that this cannot happen from, and a reader asks [`covers`] before it answers from the addresses alone.
//!
//! The Verus area `feed_delivery` mounts this file. Its law `a_covered_window_misses_no_commit` says what a reader has
//! from [`covers`], and the laws beside it carry the premise through each step of a line.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn latest(left: u64, right: u64) -> u64 { if left < right { right } else { left } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == latest(left, right)))]
fn later(left: u64, right: u64) -> u64 { if left < right { right } else { left } }

/// Where a line begins to sign that holds commits through `head` and inherited others through `birth`: after both.
/// None past the last version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> latest(head, birth) == u64::MAX,
        out is Some ==> out->Some_0 == latest(head, birth) + 1,
))]
pub(super) fn begun(head: u64, birth: u64) -> Option<u64> {
    let last = later(head, birth);
    if last == u64::MAX { None } else { Some(last + 1) }
}

/// The start once the addresses below `floor` are gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == latest(from, floor)))]
pub(super) fn trimmed(from: u64, floor: u64) -> u64 { later(from, floor) }

/// Whether every commit at or after `first` signed its addresses. A line that never signed covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (from is Some && from->Some_0 <= first)))]
pub(super) fn covers(from: Option<u64>, first: u64) -> bool {
    match from {
        Some(from) => from <= first,
        None => false,
    }
}

/// Whether a stored start can be true of a line with this head, inherited cut and floor. No step puts it further than one
/// version after the latest of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < from && from - 1 <= latest(latest(head, birth), floor)),
))]
pub(super) fn possible(from: u64, head: u64, birth: u64, floor: u64) -> bool {
    from > 0 && from - 1 <= later(later(head, birth), floor)
}
