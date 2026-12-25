//! What an image lists of a turn, a receipt and a fence reads back as it was held.
//!
//! The premise is the codec's: the fields that are read are the fields that were written. So the lists that `reopened` is
//! given are the lists of the book, which its own contract asks for. A list is read whole or not, and a book has one image.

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

/// A list with an entry that nobody can read is not read, wherever the entry stands.
fn a_list_is_read_whole_or_not<T, E, R: Fn(T) -> Result<E, &'static str>>(entries: Vec<T>, read: R, Ghost(at): Ghost<int>)
    requires
        forall|i: int| 0 <= i < entries@.len() ==> call_requires(read, (#[trigger] entries@[i],)), 0 <= at < entries@.len(),
        forall|answer: Result<E, &'static str>| #[trigger] call_ensures(read, (entries@[at],), answer) ==> answer is Err,
{
    let ghost all = entries@;
    let held = listed::every(entries, read);
    proof {
        if held is Ok { let held = held->Ok_0; assert(call_ensures(read, (all[at],), Ok(held@[at]))); }
    }
    assert(held is Err);
}

/// Two images of one book are the same bytes.
fn a_book_has_one_image<T, E, R: Copy + Fn(&[u8]) -> Result<T, E>, W: Copy + Fn(&T) -> Vec<u8>>(
    one: &[u8], other: &[u8], most_bytes: u64, read: R, write: W,
)
    requires
        forall|bytes: &[u8]| #[trigger] call_requires(read, (bytes,)), forall|value: &T| #[trigger] call_requires(write, (value,)),
        forall|value: T, a: Vec<u8>, b: Vec<u8>|
            #[trigger] call_ensures(write, (&value,), a) && #[trigger] call_ensures(write, (&value,), b) ==> a@ == b@,
{
    let first = listed::canonical(one, most_bytes, read, write);
    let second = listed::canonical(other, most_bytes, read, write);
    assert(first is Ok && second is Ok && first->Ok_0 == second->Ok_0 ==> one@ == other@);
}

} // verus!
