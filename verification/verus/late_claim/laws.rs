//! No claim goes before the key that it names, and the pass says no more than it did.

use super::late_claim::{By, Step, Told, failure, step, told};
use vstd::prelude::*;

verus! {

/// LATE-CLAIM-1: a claim that is released at once names no keyring of the cut-off writer.
fn a_claim_goes_after_its_key(by: By, ring: Option<u64>, erases_ended: bool) -> (at_once: bool)
    ensures at_once <==> !(by is Writer && ring is Some) && (by is EraseJob ==> erases_ended),
{
    matches!(step(by, ring, erases_ended), Step::Release)
}

/// LATE-CLAIM-2: every unsettled key passes through the production failure fold.
fn no_key_is_left_only_if_each_was_settled(met: &[bool], damaged: bool) -> (none_left: bool)
    ensures none_left <==> !damaged && (forall|i: int| 0 <= i < met@.len() ==> #[trigger] met@[i]),
{
    let mut failed: Option<usize> = None;
    let mut at: usize = 0;
    while at < met.len()
        invariant
            at <= met@.len(),
            failed is None ==> forall|i: int| 0 <= i < at ==> #[trigger] met@[i],
            failed matches Some(first) ==> first < at && !met@[first as int]
                && (forall|i: int| 0 <= i < first ==> #[trigger] met@[i]),
        decreases met@.len() - at,
    {
        if !met[at] {
            let broken = failure(&mut failed, false, at, at);
            assert(broken is None);
        }
        at += 1;
    }
    if let Some(first) = failed {
        assert(!met@[first as int]);
        assert(!(forall|i: int| 0 <= i < met@.len() ==> #[trigger] met@[i]));
    }
    matches!(told(failed, damaged), Told::Destroyed)
}

/// LATE-CLAIM-3: damage after a failed attempt keeps its own address without changing the retry error.
fn damage_after_a_retry(first: u64, next: u64, damaged: u64) -> (out: (Option<u64>, Told<u64>))
    ensures out == (Some(damaged), Told::Again(first)),
{
    let mut failed = Some(first);
    let address = failure(&mut failed, true, damaged, next);
    (address, told(failed, address.is_some()))
}

}
