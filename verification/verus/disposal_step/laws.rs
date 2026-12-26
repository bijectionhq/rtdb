//! A receipt says no more than was done.

use super::disposal_step::{Completion, DisposalEnd, Receipt, agreed, completion, end_of, publishable};
use vstd::prelude::*;

verus! {

/// DISPOSAL-RECEIPT-1: the receipt of a dropped log rests on the proof that the keys of exactly this log are gone.
fn a_dropped_log_has_no_receipt_without_its_proof(end: u64, proof: Option<Completion>, unjournalled: bool, leases: Option<i64>) -> (out: Option<Completion>)
    requires proof matches Some(gone) ==> gone.end != end,
    ensures out is None,
{
    completion(DisposalEnd::Dropped { end }, unjournalled, proof, false, leases)
}

/// DISPOSAL-RECEIPT-2: an unborn database that has a segment on record waits for the same proof.
fn a_recorded_segment_needs_its_proof(leases: Option<i64>) -> (out: Option<Completion>)
    ensures out is None,
{
    completion(DisposalEnd::Unborn, false, None, false, leases)
}

/// DISPOSAL-RECEIPT-3: what stands after a write covers what was asked and what stood before.
fn a_receipt_is_never_shortened(asked: Completion, current: Option<Completion>) -> (stands: Option<Completion>)
    ensures
        stands matches Some(now) ==> now.end == asked.end && asked.until <= now.until
            && (current matches Some(held) ==> held.end == now.end && held.until <= now.until),
        current matches Some(held) && held.end == asked.end ==> stands is Some,
{
    match asked.over(current) {
        Receipt::Create => Some(asked),
        Receipt::Raise(next) => Some(next),
        Receipt::Stands => current,
        Receipt::Conflict => None,
    }
}

/// DISPOSAL-RECEIPT-4: the seal of the lease row reads each lease that was recorded until then, so none runs longer than the
/// receipt, also where it was recorded after the receipt was prepared.
fn no_lease_outlasts_the_receipt(
    ending: DisposalEnd, unjournalled: bool, proof: Option<Completion>, first: Option<i64>, last: Option<i64>,
) -> (receipt: Option<Completion>)
    ensures
        receipt is Some <==> !(ending is DeclaredLoss)
            && ((ending is Unborn && unjournalled) || (proof matches Some(gone) && gone.end == end_of(ending))),
        receipt matches Some(made) ==> made.end == end_of(ending)
            && (first matches Some(until) ==> until <= made.until) && (last matches Some(until) ==> until <= made.until),
{
    let Some(prepared) = completion(ending, unjournalled, proof, false, first) else { return None };
    let Some(sealed) = prepared.joined(false, last) else { return None };
    a_receipt_is_never_shortened(sealed, Some(prepared))
}

/// DISPOSAL-RECEIPT-7: A fresh read cannot lose a late lease between sealing and publication.
fn the_final_read_covers_the_seal(prepared: Completion, pending: bool, leases: Option<i64>, fresh: Completion)
    -> (publish: bool)
    ensures
        publish ==> !pending && fresh.end == prepared.end && prepared.until <= fresh.until
            && (leases matches Some(last) ==> last <= fresh.until),
{
    let Some(bound) = prepared.joined(pending, leases) else { return false };
    publishable(bound, fresh)
}

/// DISPOSAL-RECEIPT-5: a segment key that nobody confirmed keeps the receipt away, also at the seal.
fn an_unconfirmed_key_keeps_the_receipt_away(ending: DisposalEnd, proof: Option<Completion>, prepared: Completion, leases: Option<i64>) {
    let first = completion(ending, true, proof, true, leases);
    let sealed = prepared.joined(true, leases);
    assert(first is None && sealed is None);
}

/// DISPOSAL-RECEIPT-6: a database whose records name two endings has none.
fn two_endings_are_none(endings: &[DisposalEnd])
    requires exists|i: int, j: int| 0 <= i < endings@.len() && 0 <= j < endings@.len() && #[trigger] endings@[i] != #[trigger] endings@[j],
{
    let out = agreed(endings);
    assert(out is Err);
}

}
