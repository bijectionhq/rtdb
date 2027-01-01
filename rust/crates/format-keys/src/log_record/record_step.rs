//! Record operations, local transactions, placement bounds and the numeric fields of a dedicated turn.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A missing upper bound denotes the first number past the last cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match end { Some(value) => value as int, None => 0x1_0000_0000_0000_0000 },
))]
pub(super) fn wide_end(end: Option<u64>) -> u128 {
    match end { Some(value) => u128::from(value), None => 0x1_0000_0000_0000_0000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> end >= 0x1_0000_0000_0000_0000,
    out matches Some(value) ==> value == end,
))]
pub(super) fn recorded_end(end: u128) -> Option<u64> {
    if end > u64::MAX as u128 { None } else { Some(end as u64) }
}

/// The first cell of a four-byte place has coordinate zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place * 0x1_0000_0000))]
pub(super) fn place_start(place: u32) -> u64 {
    u64::from(place) * 0x1_0000_0000
}

/// A prefix record is lossless exactly when both finite bounds are whole places.
/// Even inverted intervals must reach the fold with their original endpoints.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (start % 0x1_0000_0000 == 0
        && (end matches Some(last) ==> last % 0x1_0000_0000 == 0)),
    out matches Some((left, right)) ==> start == left * 0x1_0000_0000 && match (end, right) {
        (Some(cell), Some(place)) => cell == place * 0x1_0000_0000,
        (None, None) => true,
        _ => false,
    },
))]
pub(super) fn whole_places(start: u64, end: Option<u64>) -> Option<(u32, Option<u32>)> {
    if start % 0x1_0000_0000 != 0 { return None; }
    let right = match end {
        Some(last) => {
            if last % 0x1_0000_0000 != 0 { return None; }
            Some((last / 0x1_0000_0000) as u32)
        }
        None => None,
    };
    Some(((start / 0x1_0000_0000) as u32, right))
}

/// Why a record is refused.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Turn {
    Reserved,
    Ended,
    Lapsed,
    Redeemed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match event {
    Turn::Reserved => out == 0x12,
    Turn::Ended => out == 0x1a,
    Turn::Lapsed => out == 0x22,
    Turn::Redeemed => out == 0x2a,
}))]
pub(super) fn turn_tag(event: Turn) -> u8 {
    match event {
        Turn::Reserved => 0x12,
        Turn::Ended => 0x1a,
        Turn::Lapsed => 0x22,
        Turn::Redeemed => 0x2a,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(Turn::Reserved)) <==> tag == 0x12,
    (out == Some(Turn::Ended)) <==> tag == 0x1a && empty,
    (out == Some(Turn::Lapsed)) <==> tag == 0x22 && empty,
    (out == Some(Turn::Redeemed)) <==> tag == 0x2a,
    out is None <==> tag != 0x12 && tag != 0x2a && (!empty || (tag != 0x1a && tag != 0x22)),
))]
pub(super) fn turn_kind(tag: u8, empty: bool) -> Option<Turn> {
    if tag == turn_tag(Turn::Reserved) { return Some(Turn::Reserved); }
    if tag == turn_tag(Turn::Redeemed) { return Some(Turn::Redeemed); }
    if !empty { return None; }
    if tag == turn_tag(Turn::Ended) { return Some(Turn::Ended); }
    if tag == turn_tag(Turn::Lapsed) { return Some(Turn::Lapsed); }
    None
}
