//! Directory edits depend on occurrence counts, while publication depends on page membership.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Revision {
    Unchanged,
    Retire,
    Store(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn installable(count: usize, occupied: bool) -> bool {
    count > 0 && !occupied
}

pub(super) open spec fn membership(before: bool, after: bool) -> Option<bool> {
    if before == after { None } else { Some(after) }
}

pub(super) open spec fn action(held: usize, count: usize) -> Revision {
    if held == count { Revision::Unchanged }
    else if count == 0 { Revision::Retire }
    else { Revision::Store(count) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == installable(count, occupied)))]
pub(super) fn may_install(count: usize, occupied: bool) -> bool {
    count != 0 && !occupied
}

/// A change of owner alone neither publishes nor removes the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before || after,
    ensures out == membership(before, after),
))]
pub(super) fn page_change(before: bool, after: bool) -> Option<bool> {
    if !before { Some(true) } else if !after { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == wanted && count == occurrences),
))]
pub(super) fn entry_matches(length: u64, count: usize, wanted: u64, occurrences: usize) -> bool {
    length == wanted && count == occurrences
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == action(held, count)))]
pub(super) fn revision(held: usize, count: usize) -> Revision {
    if count == held { return Revision::Unchanged; }
    if count == 0 { Revision::Retire } else { Revision::Store(count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == Some(wanted),
))]
pub(super) fn has_length(stored: Option<u64>, wanted: u64) -> bool {
    match stored { Some(length) => length == wanted, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match prior {
        None => out == Some(0usize),
        Some((old, count)) => if old == length { out == Some(count) } else { out is None },
    },
))]
pub(super) fn prior_count(prior: Option<(u64, usize)>, length: u64) -> Option<usize> {
    match prior {
        None => Some(0),
        Some((old, count)) => if old == length { Some(count) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> wanted > length,
))]
pub(super) fn prefix_fits(wanted: usize, length: u64) -> bool {
    wanted as u64 <= length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires actual == expected ==> call_requires(digest_matches, ()),
    ensures if actual == expected { call_ensures(digest_matches, (), out) } else { !out },
))]
pub(super) fn authenticated<F: FnOnce() -> bool>(actual: u64, expected: u64, digest_matches: F) -> bool {
    actual == expected && digest_matches()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> received == expected && received <= remaining,
        out matches Some(left) ==> left + received == remaining,
))]
pub(super) fn page_remainder(remaining: u64, expected: u64, received: u64) -> Option<u64> {
    if received != expected || received > remaining { None } else { Some(remaining - received) }
}
