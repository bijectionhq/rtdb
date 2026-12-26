//! Whether the fence claims of a submission can be judged, or the fence register of the cell is asked first.
//!
//! A claim is judged by the floors that this database holds. They tell nothing of a ledger whose lineage the cell's register did
//! not confirm to this incarnation of the database. `verification/verus/fence_gate` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A register answer is valid for one database and one marker of that database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left.0 == right.0 && left.1 == right.1),
))]
pub(super) fn same_incarnation(left: (u128, u64), right: (u128, u64)) -> bool {
    left.1 == right.1 && left.0 == right.0
}

/// What the writer knows from the register at this incarnation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Register {
    /// It did not answer.
    Unavailable,
    /// The writer names a fence that it does not confirm yet.
    Pending,
    /// It was not asked.
    Unasked,
    /// It confirmed the lineages that the floors hold.
    Confirmed,
}

/// Whether the claims are judged.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Readiness {
    /// Nothing is known of the register.
    Unknown,
    /// The fence that the writer names is confirmed first.
    Named,
    /// The fence of the claim at this place is confirmed first.
    Claim(usize),
    /// Every claim is judged by the floors.
    Ready,
}

/// `enrolled` says of each claim whether the floors hold its ledger under the lineage that the claim names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> register is Unavailable,
        out is Named <==> register is Pending,
        out is Ready ==> enrolled@.len() == 0
            || register is Confirmed && forall|i: int| 0 <= i < enrolled@.len() ==> #[trigger] enrolled@[i],
        out matches Readiness::Claim(claim) ==> (forall|i: int| 0 <= i < claim ==> #[trigger] enrolled@[i]),
        out matches Readiness::Claim(claim) ==> claim < enrolled@.len()
            && (register is Unasked && claim == 0 || register is Confirmed && !enrolled@[claim as int]),
))]
pub fn readiness(register: Register, enrolled: &[bool]) -> Readiness {
    match register {
        Register::Unavailable => return Readiness::Unknown,
        Register::Pending => return Readiness::Named,
        Register::Unasked => return if enrolled.is_empty() { Readiness::Ready } else { Readiness::Claim(0) },
        Register::Confirmed => {}
    }
    let mut claim = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            claim <= enrolled@.len(),
            register is Confirmed,
            forall|i: int| 0 <= i < claim ==> #[trigger] enrolled@[i],
        decreases enrolled@.len() - claim,
    ))]
    while claim < enrolled.len() {
        if !enrolled[claim] { return Readiness::Claim(claim); }
        claim += 1;
    }
    Readiness::Ready
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_answers_do_not_follow_a_name_across_incarnations() {
        assert!(same_incarnation((1, 2), (1, 2)));
        assert!(!same_incarnation((1, 2), (1, 3)));
        assert!(!same_incarnation((1, 2), (1 + (1 << 127), 2)));
    }

    #[test]
    fn claims_are_judged_only_over_confirmed_lineages() {
        assert_eq!(readiness(Register::Confirmed, &[true, true]), Readiness::Ready);
        assert_eq!(readiness(Register::Confirmed, &[true, false, false]), Readiness::Claim(1));
        assert_eq!(readiness(Register::Unasked, &[true]), Readiness::Claim(0), "a tag from another incarnation confirms nothing");
        assert_eq!((readiness(Register::Unasked, &[]), readiness(Register::Confirmed, &[])), (Readiness::Ready, Readiness::Ready));
        assert_eq!((readiness(Register::Unavailable, &[]), readiness(Register::Pending, &[])), (Readiness::Unknown, Readiness::Named));
    }
}
