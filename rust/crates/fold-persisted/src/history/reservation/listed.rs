//! The fields that an image lists of the reservation book, as the book holds them. A missing field, a digest of another
//! length and a fence above the sequence floor are refused by the name of the field.
//!
//! `verification/verus/listed_turns` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::grants::{LiveReservation, ReservationRedemption};

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn is_digest(bytes: Option<Vec<u8>>) -> bool { bytes matches Some(bytes) && bytes@.len() == 32 }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> is_digest(bytes),
    out matches Some(digest) ==> digest@ == bytes->0@,
))]
fn digest(bytes: Option<Vec<u8>>) -> Option<[u8; 32]> {
    let Some(bytes) = bytes else { return None; };
    if bytes.len() != 32 { return None; }
    let mut digest = [0u8; 32];
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= 32, bytes@.len() == 32, forall|i: int| 0 <= i < at ==> #[trigger] digest@[i] == bytes@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        digest[at] = bytes[at];
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(digest@ =~= bytes@); }
    Some(digest)
}

/// A listed live turn. It takes its charge from its receipt, so it has none yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
