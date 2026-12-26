//! What a declaration, a mask and an expectation may state of the structural epochs, and what a refusal carries of them.
//!
//! `verification/verus/w18_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of the declaration of a dependency domain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Declared {
    Admitted,
    /// The domain is known with another partitioning.
    Reshaped,
    /// It is a new domain and the database has no room for one more.
    TooMany,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn names_some(catalog: bool, erasure: bool, entries: usize) -> bool { catalog || erasure || entries > 0 }

pub open spec fn once_each(entries: usize, distinct: usize, most: usize) -> bool { distinct == entries && entries <= most }

/// The refusal carries the place of an entry, which has 32 bits.
pub open spec fn is_place(carried: Option<u64>) -> bool { carried matches Some(at) && at <= u32::MAX }

}

/// Whether one more domain can be declared beside so many.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held < most))]
pub(super) fn has_room(held: usize, most: usize) -> bool {
    held < most
}

/// `same_shape` is none where no change has declared the domain. A known domain needs no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted <==> same_shape == Some(true) || (same_shape is None && room),
        out is Reshaped <==> same_shape == Some(false),
        out is TooMany <==> same_shape is None && !room,
))]
pub(super) fn declares(same_shape: Option<bool>, room: bool) -> Declared {
    match same_shape {
        Some(true) => Declared::Admitted,
        Some(false) => Declared::Reshaped,
        None => if room { Declared::Admitted } else { Declared::TooMany },
    }
}

/// The bucket of the row's key, and the first one for a whole domain, which has no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key matches Some(bucket) ==> bucket < 64,
    ensures
        out < 64,
        key matches Some(bucket) ==> out == bucket,
        key is None ==> out == 0,
))]
pub(super) fn row_bucket(key: Option<u8>) -> u8 {
    match key {
        Some(bucket) => bucket,
        None => 0,
    }
}

/// An epoch that a mask names stays named whatever else is added to the mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named || adds))]
pub(super) fn either(named: bool, adds: bool) -> bool {
    named || adds
}

/// Whether a mask names an epoch that the other one, which was folded already, does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named && !folded))]
pub(super) fn is_fresh(named: bool, folded: bool) -> bool {
    named && !folded
}

/// Whether an expectation names any epoch at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_some(catalog, erasure, entries)))]
pub(super) fn names_any(catalog: bool, erasure: bool, entries: usize) -> bool {
    catalog || erasure || entries > 0
}

/// Whether the entries are not too many and none of them stands there twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> once_each(entries, distinct, most)))]
pub(super) fn names_once(entries: usize, distinct: usize, most: usize) -> bool {
    distinct == entries && entries <= most
}

/// Whether these epochs make an expectation.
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

/// An epoch as a refusal carries it: `null` says that it was not observed, and what is no number says nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        null ==> out == Some(None::<u64>),
        !null && number is None ==> out is None,
        !null && number is Some ==> out == Some(number),
))]
pub(super) fn carried_epoch(null: bool, number: Option<u64>) -> Option<Option<u64>> {
    if null {
        return Some(None);
    }
    match number {
        Some(epoch) => Some(Some(epoch)),
        None => None,
    }
}
