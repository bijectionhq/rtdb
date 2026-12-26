//! What the wire of a join-order plan may state: how long names are, how many steps and columns there are, and which
//! ordinals and flags survive the way there and back.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A name of this many bytes is there and is no longer than `most`.
pub open spec fn named(length: usize, most: usize) -> bool {
    0 < length && length <= most
}

/// The ordinals of the wire are the places of the plan, one for one and in order.
pub open spec fn same_ordinals(places: Seq<usize>, wire: Seq<u32>) -> bool {
    &&& places.len() == wire.len()
    &&& forall|i: int| 0 <= i < wire.len() ==> #[trigger] wire[i] == places[i]
}

/// Some byte of a database id is set.
pub open spec fn some_set(id: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < id.len() && #[trigger] id[i] != 0
}

}

/// Whether a table, an index or a column has a name that a plan may carry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named(length, most)))]
pub(super) fn identifier_fits(length: usize, most: usize) -> bool {
    length != 0 && length <= most
}

/// The same of a column that a step can leave out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length is None || named(length->0, most)),
))]
pub(super) fn optional_fits(length: Option<usize>, most: usize) -> bool {
    match length {
        Some(length) => identifier_fits(length, most),
        None => true,
    }
}

/// Whether a replica may wait this long.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> wait > most))]
pub(super) fn wait_fits(wait: u32, most: u32) -> bool {
    wait <= most
}

/// Whether a list that must not be empty has at most `most` entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (1 <= count && count <= most)))]
pub(super) fn names_some(count: usize, most: usize) -> bool {
    count >= 1 && count <= most
}

/// Whether neither the parents of a step nor the steps before it are more than a plan has relationships.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (parents > most || barriers > most),
))]
pub(super) fn dependencies_fit(parents: usize, barriers: usize, most: usize) -> bool {
    parents <= most && barriers <= most
}

/// Whether an answer orders as many steps as the request has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordered == steps))]
pub(super) fn orders_each(ordered: usize, steps: usize) -> bool {
    ordered == steps
}

/// The wire form of a place, or none where 32 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> place > u32::MAX,
        out matches Some(ordinal) ==> ordinal == place,
))]
fn ordinal_of(place: usize) -> Option<u32> {
    if place > u32::MAX as usize { None } else { Some(place as u32) }
}

/// The wire form of each place, or none where 32 bits do not hold one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(wire) => same_ordinals(places@, wire@),
        None => exists|i: int| 0 <= i < places@.len() && #[trigger] places@[i] > u32::MAX,
    },
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn ordinals(places: &[usize]) -> Option<Vec<u32>> {
    let mut wire: Vec<u32> = Vec::with_capacity(places.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= places@.len(),
            wire@.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] wire@[i] == places@[i],
        decreases places@.len() - at,
    ))]
    while at < places.len() {
        match ordinal_of(places[at]) {
            Some(ordinal) => wire.push(ordinal),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(places@[at as int] > u32::MAX); }
                return None;
            }
        }
        at += 1;
    }
    Some(wire)
}

/// The place that each ordinal of the wire names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures same_ordinals(out@, wire@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn places(wire: &[u32]) -> Vec<usize> {
    let mut named: Vec<usize> = Vec::with_capacity(wire.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= wire@.len(),
            named@.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] wire@[i] == named@[i],
        decreases wire@.len() - at,
    ))]
    while at < wire.len() {
        named.push(wire[at] as usize);
        at += 1;
    }
    named
}

/// Whether an id names a database. The one of zeros alone names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> some_set(id@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn names_database(id: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= id@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == 0,
        decreases id@.len() - at,
    ))]
    while at < id.len() {
        if id[at] != 0 {
            return true;
        }
        at += 1;
    }
    false
}

/// The four flags of a disclosure in their order, or none where the sender left one of them out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (rows is None || clear is None || units is None || expiry is None),
        out matches Some(said) ==> rows == Some(said.0) && clear == Some(said.1) && units == Some(said.2) && expiry == Some(said.3),
))]
pub(super) fn all_said(
    rows: Option<bool>, clear: Option<bool>, units: Option<bool>, expiry: Option<bool>,
) -> Option<(bool, bool, bool, bool)> {
    match (rows, clear, units, expiry) {
        (Some(rows), Some(clear), Some(units), Some(expiry)) => Some((rows, clear, units, expiry)),
        _ => None,
    }
}
