//! Move a charge without claiming or returning any bytes on the budget.

#![allow(unexpected_cfgs)]

use super::{held::Held, memory_step::{AbsorbCheck, absorb_precheck}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    DifferentBudget,
    HasBacking,
    TooLarge,
}

/// A dependent source must keep its charge beside its backing.
/// The destination may itself depend on other allocations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(Refused::DifferentBudget) <==> !same_budget,
        out == Err(Refused::HasBacking) <==> same_budget && !independent,
        out == Err(Refused::TooLarge) <==> same_budget && independent
            && old(destination).spec_bytes() + old(source).spec_bytes() > usize::MAX,
        out is Ok <==> same_budget && independent
            && old(destination).spec_bytes() + old(source).spec_bytes() <= usize::MAX,
        out is Err ==> final(destination).spec_bytes() == old(destination).spec_bytes()
            && final(source).spec_bytes() == old(source).spec_bytes(),
        out is Ok ==> final(source).spec_bytes() == 0,
        final(destination).spec_bytes() + final(source).spec_bytes()
            == old(destination).spec_bytes() + old(source).spec_bytes(),
))]
pub(super) fn move_charge(
    destination: &mut Held, source: &mut Held, same_budget: bool, independent: bool,
) -> Result<(), Refused> {
    match absorb_precheck(same_budget, independent) {
        AbsorbCheck::DifferentBudget => Err(Refused::DifferentBudget),
        AbsorbCheck::HasBacking => Err(Refused::HasBacking),
        AbsorbCheck::Admitted => {
            if destination.join(source) { Ok(()) } else { Err(Refused::TooLarge) }
        }
    }
}
