//! What a mask and an expectation may state of the versions of a database, and what a refusal carries of them.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn names_some(catalog: bool, erasure: bool, entries: usize) -> bool { catalog || erasure || entries > 0 }

pub open spec fn once_each(entries: usize, distinct: usize, most: usize) -> bool { distinct == entries && entries <= most }

/// The refusal carries the place of an entry, which has 32 bits.
pub open spec fn is_place(carried: Option<u64>) -> bool { carried matches Some(at) && at <= u32::MAX }

}

/// A version that a mask names stays named whatever else is added to the mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named || adds))]
pub(super) fn either(named: bool, adds: bool) -> bool {
    named || adds
}

/// Whether a mask names a version that the other one, which was folded already, does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named && !folded))]
pub(super) fn is_fresh(named: bool, folded: bool) -> bool {
    named && !folded
}

/// Whether an expectation names any version at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_some(catalog, erasure, entries)))]
pub(super) fn names_any(catalog: bool, erasure: bool, entries: usize) -> bool {
    catalog || erasure || entries > 0
}

/// Whether the entries are not too many and none of them stands there twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> once_each(entries, distinct, most)))]
pub(super) fn names_once(entries: usize, distinct: usize, most: usize) -> bool {
    distinct == entries && entries <= most
}

/// Whether these versions make an expectation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> names_some(catalog, erasure, entries) && once_each(entries, distinct, most),
))]
pub(super) fn is_well_formed(catalog: bool, erasure: bool, entries: usize, distinct: usize, most: usize) -> bool {
    names_once(entries, distinct, most) && names_any(catalog, erasure, entries)
}

/// The place of an entry as a refusal carries it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> is_place(carried),
        out matches Some(at) ==> carried == Some(at as u64),
))]
pub(super) fn carried_place(carried: Option<u64>) -> Option<u32> {
    match carried {
        Some(at) => if at <= u32::MAX as u64 { Some(at as u32) } else { None },
        None => None,
    }
}

/// The places of the entries that differed, in their order. One that is not a place spoils them all.
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the index and the sum in range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(places) ==> places@.len() == carried@.len()
            && forall|i: int| 0 <= i < places@.len() ==> carried@[i] == Some((#[trigger] places@[i]) as u64),
        out is None ==> exists|i: int| 0 <= i < carried@.len() && !is_place(#[trigger] carried@[i]),
))]
pub(super) fn carried_places(carried: &[Option<u64>]) -> Option<Vec<u32>> {
    let mut places: Vec<u32> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= carried@.len(), places@.len() == next,
            forall|i: int| 0 <= i < places@.len() ==> carried@[i] == Some((#[trigger] places@[i]) as u64),
        decreases carried@.len() - next,
    ))]
    while next < carried.len() {
        let Some(place) = carried_place(carried[next]) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!is_place(carried@[next as int])); }
            return None;
        };
        places.push(place);
        next += 1;
    }
    Some(places)
}

/// A version as a refusal carries it: `null` says that it was not observed, and what is no number says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        null ==> out == Some(None::<u64>),
        !null && number is None ==> out is None,
        !null && number is Some ==> out == Some(number),
))]
pub(super) fn carried_version(null: bool, number: Option<u64>) -> Option<Option<u64>> {
    if null {
        return Some(None);
    }
    match number {
        Some(version) => Some(Some(version)),
        None => None,
    }
}
