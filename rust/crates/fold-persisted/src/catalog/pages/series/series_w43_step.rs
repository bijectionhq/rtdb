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
