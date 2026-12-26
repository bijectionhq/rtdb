//! Record operations, local transactions and the numeric fields of a dedicated turn.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a record is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal {
    /// A Beacon has no operation to write.
    Beacon,
    /// The tag beside the payload is not the one in it.
    Tag,
    /// The commit does not hold the transaction that it calls local.
    Local,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The commit holds the transaction that it calls local, if it calls one so.
pub(super) open spec fn names_held(local: Option<usize>, held: nat) -> bool {
    match local {
        Some(index) => index < held,
        None => true,
    }
}

}

/// The operation that a record writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match carried {
        Some(operation) => out == Ok::<T, Refusal>(operation),
        None => out == Err::<T, Refusal>(Refusal::Beacon),
    },
))]
pub(super) fn operation<T>(carried: Option<T>) -> Result<T, Refusal> {
    match carried {
        Some(operation) => Ok(operation),
        None => Err(Refusal::Beacon),
    }
}

/// A turn sequence and a redemption lease must both be present and strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (field is Some && field->Some_0 > 0),
        out is Some ==> out == field,
))]
pub(super) fn positive_turn_field(field: Option<u64>) -> Option<u64> {
    match field {
        Some(value) => if value > 0 { Some(value) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stated == read,
))]
pub(super) fn same_tag(stated: u32, read: u32) -> bool {
    stated == read
}

/// Refuses a payload whose own tag is not the stated one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> stated == read,
        out matches Err(refusal) ==> refusal is Tag,
))]
pub(super) fn agrees(stated: u32, read: u32) -> Result<(), Refusal> {
    if same_tag(stated, read) { Ok(()) } else { Err(Refusal::Tag) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index < held,
))]
pub(super) fn is_held(index: usize, held: usize) -> bool {
    index < held
}

/// The place of the local transaction among those that a commit holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> names_held(local, held as nat),
        out matches Ok(place) ==> place == local,
        out matches Err(refusal) ==> refusal is Local,
))]
pub(super) fn local_place(local: Option<usize>, held: usize) -> Result<Option<usize>, Refusal> {
    match local {
        Some(index) => if is_held(index, held) { Ok(Some(index)) } else { Err(Refusal::Local) },
        None => Ok(None),
    }
}

/// The local transaction of a commit, none where it names none.
#[allow(clippy::indexing_slicing, reason = "The place is one that the commit holds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> names_held(local, held@.len()),
        out matches Ok(None) ==> local is None,
        out matches Ok(Some(transaction)) ==> local is Some && *transaction == held@[local->Some_0 as int],
        out matches Err(refusal) ==> refusal is Local,
))]
pub(super) fn local_of<T>(held: &[T], local: Option<usize>) -> Result<Option<&T>, Refusal> {
    match local_place(local, held.len()) {
        Ok(Some(index)) => Ok(Some(&held[index])),
        Ok(None) => Ok(None),
        Err(refusal) => Err(refusal),
    }
}
