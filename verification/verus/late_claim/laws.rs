//! No claim goes before the key that it names, and the pass says no more than it did.

use super::late_claim::{By, Step, Told, step, told};
use vstd::prelude::*;

verus! {

/// LATE-CLAIM-1: a claim that is released at once names no keyring of the cut-off writer.
fn a_claim_goes_after_its_key(by: By, ringed: bool, erases_ended: bool) -> (at_once: bool)
    ensures at_once ==> !(by is Writer && ringed) && (by is EraseJob ==> erases_ended),
{
    matches!(step(by, ringed, erases_ended), Step::Release)
}

/// LATE-CLAIM-2: a pass that settled `settled` of the keys that it met says that none is left only if it settled every one.
fn no_key_is_left_only_if_each_was_settled(met: &[bool], damaged: bool) -> (none_left: bool)
    ensures none_left ==> !damaged && forall|i: int| 0 <= i < met@.len() ==> #[trigger] met@[i],
{
    let mut failed = false;
    let mut at: usize = 0;
    while at < met.len()
        invariant at <= met@.len(), !failed ==> forall|i: int| 0 <= i < at ==> #[trigger] met@[i],
        decreases met@.len() - at,
    {
        if !met[at] { failed = true; }
        at += 1;
    }
    matches!(told(failed, damaged), Told::Destroyed)
}

}
