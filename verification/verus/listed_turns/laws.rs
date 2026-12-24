//! What an image lists of a turn, a receipt and a fence reads back as it was held.
//!
//! The premise is the codec's: the fields that are read are the fields that were written. So the lists that `reopened` is
//! given are the lists of the book, which its own contract asks for.

use vstd::prelude::*;

use crate::{grants::{LiveReservation, ReservationRedemption}, listed};

verus! {

fn a_turn_is_read_back(sequence: u64, held: LiveReservation, principal: Vec<u8>, footprint: Vec<u8>, most_bytes: u64)
    requires principal@ == held.principal@, footprint@ == held.footprint@, held.footprint@.len() <= most_bytes,
{
    let read = listed::turn(Some(sequence), Some(principal), Some(held.lapse), Some(footprint), most_bytes);
    assert(read matches Ok((at, turn)) && at == sequence && turn.principal@ == held.principal@ && turn.lapse == held.lapse
        && turn.footprint@ == held.footprint@ && turn.lease_micros is None);
}

fn a_receipt_is_read_back(predecessor: u64, attempt: [u8; 32], held: ReservationRedemption, written: Vec<u8>, principal: Option<Vec<u8>>)
    requires
        written@ == attempt@, principal is Some <==> held.principal is Some,
        held.principal matches Some(holder) ==> principal->0@ == holder@,
{
    let read = listed::receipt(Some(predecessor), Some(written), Some(held.sequence), Some(held.lapse), Some(held.lease_micros), principal);
    assert(read matches Ok(((at, by), receipt)) && at == predecessor && by@ == attempt@ && receipt.sequence == held.sequence
        && receipt.lapse == held.lapse && receipt.lease_micros == held.lease_micros
        && (receipt.principal is Some <==> held.principal is Some)
        && (held.principal matches Some(holder) ==> receipt.principal->0@ == holder@));
}

/// A fence that a restore set reads back, and one above the sequence floor does not.
fn a_fence_is_read_back(through_sequence: u64, through: u64, marker: u64, cap: u64) {
    let read = listed::fence(through_sequence, Some(through), Some(marker), Some(cap));
    assert(through <= through_sequence ==> (read matches Ok(found) && found == (through, marker, cap)));
    assert(through > through_sequence ==> read is Err);
}

} // verus!
