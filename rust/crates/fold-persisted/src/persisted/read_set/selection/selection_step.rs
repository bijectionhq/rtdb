//! Which puts and versions of a table a filtered fork takes, and which place entries it keeps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn older(first: Option<i64>, at: i64) -> bool {
    first matches Some(held) ==> at < held
}

}

/// Whether a put is older than the first one of its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> older(first, at),
))]
pub(super) fn precedes(first: Option<i64>, at: i64) -> bool {
    match first { Some(held) => at < held, None => true }
}

/// Whether the filter takes the row that a put names. A put that names none is not taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> contained == Some(true),
))]
pub(super) fn selects_row(contained: Option<bool>) -> bool {
    match contained { Some(within) => within, None => false }
}

/// Whether the fork takes a version of a selected row or entry. `seen` is what the versions of a place's entry decide, and
/// `None` for an event of any other table, which is taken whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seen != Some(false),
))]
pub(super) fn takes_version(seen: Option<bool>) -> bool {
    match seen { Some(taken) => taken, None => true }
}

/// The entry with the versions seen so far, or a new one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { Some(entry) => entry, None => unseen },
))]
pub(super) fn seen_entry<T>(held: Option<T>, unseen: T) -> T {
    match held { Some(entry) => entry, None => unseen }
}

/// The entry to keep. One that the fork does not select is weighed anew at its next version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> selected,
        out matches Some(kept) ==> kept == entry,
))]
pub(super) fn kept_entry<T>(selected: bool, entry: T) -> Option<T> {
    if selected { Some(entry) } else { None }
}
