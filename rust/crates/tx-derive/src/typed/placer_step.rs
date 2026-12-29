//! Which storage keys of a typed row can be placed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A part of a key is stated and not longer than it may be.
pub open spec fn fits(length: usize, most: usize) -> bool { 1 <= length <= most }

}

/// Whether one part of a key, its place or its id, has a length that is allowed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(length, most)))]
pub(super) fn part_fits(length: usize, most: usize) -> bool {
    length != 0 && length <= most
}

/// Whether a storage key names a place and an id. `parts` are their lengths, where the key splits at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parts matches Some(both) && fits(both.0, most) && fits(both.1, most)),
))]
pub(super) fn key_fits(parts: Option<(usize, usize)>, most: usize) -> bool {
    match parts {
        Some((place, id)) => part_fits(place, most) && part_fits(id, most),
        None => false,
    }
}

/// Only a table absent from the snapshot and distinct from the bound parent needs a definition lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !present && !parent ==> call_requires(defined, ()),
    ensures
        present || parent ==> out,
        !present && !parent ==> call_ensures(defined, (), out),
))]
pub(super) fn table_known<F: FnOnce() -> bool>(present: bool, parent: bool, defined: F) -> bool {
    if present || parent { true } else { defined() }
}
