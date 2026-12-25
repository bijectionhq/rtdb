// What the judge of the fence claims relies on.
use crate::fence_gate::*;
use vstd::prelude::*;

verus! {

/// A claim is judged only by a floor whose lineage the register confirmed.
pub(crate) fn a_claim_is_judged_by_a_confirmed_floor(register: Register, enrolled: &[bool], claim: usize) -> (judged: bool)
    requires claim < enrolled@.len(),
    ensures judged ==> register is Confirmed && enrolled@[claim as int],
{
    match readiness(register, enrolled) {
        Readiness::Ready => true,
        _ => false,
    }
}

/// A submission without a claim asks for no fence that it does not name.
pub(crate) fn no_claim_asks_for_nothing(register: Register, enrolled: &[bool]) -> (asks: bool)
    requires enrolled@.len() == 0,
    ensures asks ==> register is Pending,
{
    match readiness(register, enrolled) {
        Readiness::Named | Readiness::Claim(_) => true,
        Readiness::Unknown | Readiness::Ready => false,
    }
}

}
