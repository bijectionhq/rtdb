//! The forms of the units that copies under a hold carry, and what an attachment cell says of its row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an attachment cell says of the units of its row.
#[derive(Clone, Copy)]
pub enum Carried {
    /// The row carries no unit.
    Nothing,
    /// The cell lists the units.
    Listed,
    /// The row may carry a unit that nobody can read.
    Unreadable,
}

#[cfg(verus_keep_ghost)]
verus! {
/// How many bytes of a unit of `length` bytes route it.
pub open spec fn routed(length: int) -> int {
    if length < 8 { length } else { 8 }
}

/// A unit that keeps the anchor of `unit`: its routing bytes, then the tag, then the digest.
pub open spec fn anchored_form(unit: Seq<u8>, tag: Seq<u8>, digest: Seq<u8>) -> Seq<u8> {
    unit.take(routed(unit.len() as int)) + tag + digest
}

pub open spec fn cell_carries(absent: bool, listed: bool) -> Carried {
    if absent { Carried::Nothing } else if listed { Carried::Listed } else { Carried::Unreadable }
}
}

/// An absent or null cell carries nothing. Any other cell that is no list is not a row without units.
#[cfg_attr(not(feature = "arrow"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cell_carries(absent, listed),
))]
pub(super) fn carried(absent: bool, listed: bool) -> Carried {
    if absent {
        Carried::Nothing
    } else if listed {
        Carried::Listed
    } else {
        Carried::Unreadable
    }
}

/// How many bytes of a unit are its anchor: the first eight, or all of a shorter one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == routed(length as int), out <= length, out <= 8,
))]
pub(super) fn anchor_length(length: usize) -> usize {
    if length < 8 { length } else { 8 }
}

/// `start` with `more` behind it.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == start@ + more@,
))]
pub(super) fn appended(start: Vec<u8>, more: &[u8]) -> Vec<u8> {
    let mut whole = start;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= more@.len(),
            whole@.len() == start@.len() + next,
            forall|i: int| 0 <= i < start@.len() ==> #[trigger] whole@[i] == start@[i],
            forall|i: int| 0 <= i < next ==> whole@[start@.len() + i] == #[trigger] more@[i],
        decreases more@.len() - next,
    ))]
    while next < more.len() {
        whole.push(more[next]);
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(whole@ =~= start@ + more@); }
    whole
}

/// The unit that stands behind `tag` alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == tag@ + identity@,
))]
pub(super) fn tagged(tag: &[u8], identity: &[u8]) -> Vec<u8> {
    let named = appended(Vec::new(), tag);
    #[cfg(verus_keep_ghost)]
    proof! { assert(named@ =~= tag@); }
    appended(named, identity)
}

/// The unit that keeps the anchor of `unit` in front of `tag`, so both have one cell.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == anchored_form(unit@, tag@, digest@),
))]
pub(super) fn anchored(unit: &[u8], tag: &[u8], digest: &[u8]) -> Vec<u8> {
    let length = anchor_length(unit.len());
    let mut routing: Vec<u8> = Vec::new();
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= length, length <= unit@.len(), routing@.len() == next,
            forall|i: int| 0 <= i < next ==> #[trigger] routing@[i] == unit@[i],
        decreases length - next,
    ))]
    while next < length {
        routing.push(unit[next]);
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(routing@ =~= unit@.take(length as int)); }
    appended(appended(routing, tag), digest)
}

/// Whether a ledger of `protections` entries can answer for one at all. An empty one is asked no digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (protections > 0),
))]
pub(super) fn can_answer(protections: usize) -> bool {
    protections != 0
}
