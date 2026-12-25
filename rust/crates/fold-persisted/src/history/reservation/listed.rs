//! The fields that an image lists of the reservation book, as the book holds them. A missing field, a digest of another
//! length and a fence above the sequence floor are refused by the name of the field. A list is taken whole or not at all, and an
//! image only in the one form that its writer gives it.
//!
//! `verification/verus/listed_turns` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::grants::{LiveReservation, ReservationRedemption};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(crate) open spec fn is_digest(bytes: Option<Vec<u8>>) -> bool { bytes matches Some(bytes) && bytes@.len() == 32 }

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Some <==> is_digest(bytes),
    out matches Some(digest) ==> digest@ == bytes->0@,
))]
fn digest(bytes: Option<Vec<u8>>) -> Option<[u8; 32]> {
    let Some(bytes) = bytes else { return None; };
    if bytes.len() != 32 { return None; }
    let mut digest = [0u8; 32];
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant at <= 32, bytes@.len() == 32, forall|i: int| 0 <= i < at ==> #[trigger] digest@[i] == bytes@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        digest[at] = bytes[at];
        at += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(digest@ =~= bytes@); }
    Some(digest)
}

/// A listed live turn. It takes its charge from its receipt, so it has none yet.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok <==> sequence is Some && is_digest(principal) && lapse is Some
        && (footprint matches Some(footprint) && footprint@.len() <= most_bytes),
    out matches Ok((at, turn)) ==> Some(at) == sequence && turn.principal@ == principal->0@ && Some(turn.lapse) == lapse
        && turn.footprint@ == footprint->0@ && turn.lease_micros is None,
))]
pub(super) fn turn(
    sequence: Option<u64>, principal: Option<Vec<u8>>, lapse: Option<i64>, footprint: Option<Vec<u8>>, most_bytes: u64,
) -> Result<(u64, LiveReservation), &'static str> {
    let Some(sequence) = sequence else { return Err("a reservation's sequence"); };
    let Some(principal) = digest(principal) else { return Err("a 32-byte reservation principal"); };
    let Some(lapse) = lapse else { return Err("a reservation's lapse"); };
    let Some(footprint) = footprint else { return Err("a reservation's footprint"); };
    if footprint.len() as u64 > most_bytes { return Err("a reservation's footprint within its byte budget"); }
    Ok((sequence, LiveReservation { principal, lapse, footprint, lease_micros: None }))
}

/// A listed receipt, after the predecessor and the attempt of its conflict. One without a principal names none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok <==> predecessor is Some && is_digest(attempt) && sequence is Some && lapse is Some && lease_micros is Some
        && (principal is Some ==> is_digest(principal)),
    out matches Ok(((at, by), receipt)) ==> {
        &&& Some(at) == predecessor && by@ == attempt->0@
        &&& Some(receipt.sequence) == sequence && Some(receipt.lapse) == lapse && Some(receipt.lease_micros) == lease_micros
        &&& receipt.principal is Some <==> principal is Some
        &&& receipt.principal matches Some(holder) ==> holder@ == principal->0@
    },
))]
#[allow(clippy::type_complexity)]
pub(super) fn receipt(
    predecessor: Option<u64>, attempt: Option<Vec<u8>>, sequence: Option<u64>, lapse: Option<i64>, lease_micros: Option<u64>,
    principal: Option<Vec<u8>>,
) -> Result<((u64, [u8; 32]), ReservationRedemption), &'static str> {
    let Some(predecessor) = predecessor else { return Err("a redemption's predecessor"); };
    let Some(attempt) = digest(attempt) else { return Err("a 32-byte redemption attempt"); };
    let Some(sequence) = sequence else { return Err("a redemption's sequence"); };
    let Some(lapse) = lapse else { return Err("a redemption's lapse"); };
    let Some(lease_micros) = lease_micros else { return Err("a redemption's lease"); };
    let principal = if principal.is_some() {
        let Some(principal) = digest(principal) else { return Err("a 32-byte redemption principal"); };
        Some(principal)
    } else {
        None
    };
    Ok(((predecessor, attempt), ReservationRedemption { sequence, lapse, lease_micros, principal }))
}

/// The last ended turn, the marker and the cut of a listed restore fence.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok <==> (through matches Some(through) && through <= through_sequence) && marker is Some && cap is Some,
    out matches Ok((ended, restore, cut)) ==> Some(ended) == through && Some(restore) == marker && Some(cut) == cap,
))]
pub(super) fn fence(
    through_sequence: u64, through: Option<u64>, marker: Option<u64>, cap: Option<u64>,
) -> Result<(u64, u64, u64), &'static str> {
    let Some(through) = through else { return Err("a reservation fence's sequence"); };
    if through > through_sequence { return Err("a reservation fence at or below the sequence floor"); }
    let Some(marker) = marker else { return Err("a reservation fence's restore marker"); };
    let Some(cap) = cap else { return Err("a reservation fence's cut"); };
    Ok((through, marker, cap))
}

/// Each of `entries` as `read` takes it, in order. An entry that it refuses refuses the list.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|i: int| 0 <= i < entries@.len() ==> call_requires(read, (#[trigger] entries@[i],)),
    ensures
        out matches Ok(held) ==> held@.len() == entries@.len()
            && forall|i: int| 0 <= i < held@.len() ==> call_ensures(read, (entries@[i],), Ok(#[trigger] held@[i])),
        out matches Err(missing) ==> exists|i: int| 0 <= i < entries@.len() && call_ensures(read, (#[trigger] entries@[i],), Err(missing)),
))]
pub(super) fn every<T, E, R: Fn(T) -> Result<E, &'static str>>(entries: Vec<T>, read: R) -> Result<Vec<E>, &'static str> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost all = entries@; }
    let mut held: Vec<E> = Vec::with_capacity(entries.len());
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all, all == entries@, held@.len() == iter.index@,
            forall|i: int| 0 <= i < all.len() ==> call_requires(read, (#[trigger] all[i],)),
            forall|i: int| 0 <= i < held@.len() ==> call_ensures(read, (all[i],), Ok(#[trigger] held@[i])),
    ))]
    for entry in entries {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(entry == all[iter.index@ as int]); }
        match read(entry) {
            Ok(one) => held.push(one),
            Err(missing) => return Err(missing),
        }
    }
    Ok(held)
}

/// Why the bytes of an image are refused.
pub(super) enum Refused<E> {
    /// They are more than the budget.
    TooLong,
    Unreadable(E),
    /// They hold a value whose writer gives other bytes, so something in them would be lost.
    OtherForm,
}

/// The value of `bytes`, which are within the budget and just what `write` makes of it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(read, (bytes,)), forall|value: &T| #[trigger] call_requires(write, (value,)),
    ensures
        out matches Ok(value) ==> bytes@.len() <= most_bytes && call_ensures(read, (bytes,), Ok(value))
            && exists|written: Vec<u8>| #[trigger] call_ensures(write, (&value,), written) && written@ == bytes@,
        out matches Err(Refused::TooLong) ==> bytes@.len() > most_bytes,
        out matches Err(Refused::Unreadable(error)) ==> call_ensures(read, (bytes,), Err(error)),
        out matches Err(Refused::OtherForm) ==> exists|value: T, written: Vec<u8>|
            call_ensures(read, (bytes,), Ok(value)) && #[trigger] call_ensures(write, (&value,), written) && written@ != bytes@,
))]
pub(super) fn canonical<T, E, R: Fn(&[u8]) -> Result<T, E>, W: Fn(&T) -> Vec<u8>>(
    bytes: &[u8], most_bytes: u64, read: R, write: W,
) -> Result<T, Refused<E>> {
    if bytes.len() as u64 > most_bytes { return Err(Refused::TooLong); }
    let value = match read(bytes) {
        Ok(value) => value,
        Err(error) => return Err(Refused::Unreadable(error)),
    };
    let written = write(&value);
    if written.as_slice() != bytes { return Err(Refused::OtherForm); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(written@ =~= bytes@); }
    Ok(value)
}
