//! Which of the erases that a database was born owing a root still owes at its cut.
//!
//! `verification/verus/birth_debt` mounts this file. The link area `birth_debt` proves [`stands`] to be the debt that Lean
//! `RecoveredImage.outstanding` keeps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An erase whose first resolution in this history is at `resolved` stands unresolved at `through`.
// lean-link: birth_debt
pub(super) open spec fn stands(resolved: Option<u64>, through: u64) -> bool {
    match resolved { Some(first) => through < first, None => true }
}

/// `owed` names, in order, each erase before `end` that stands unresolved at `through`, and no other.
pub(super) open spec fn names_the_debt(owed: Seq<usize>, resolved: Seq<Option<u64>>, end: int, through: u64) -> bool {
    &&& forall|i: int| 0 <= i < owed.len() ==> (#[trigger] owed[i]) < end && stands(resolved[owed[i] as int], through)
    &&& forall|i: int, j: int| 0 <= i < j < owed.len() ==> owed[i] < owed[j]
    &&& forall|at: usize| at < end && stands(#[trigger] resolved[at as int], through) ==> owed.contains(at)
}

} // verus!

/// The places of the erases that a root cut at `through` still owes. `resolved` holds the version of the first resolution of
/// each erase, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures names_the_debt(out@, resolved@, resolved@.len() as int, through)))]
pub(super) fn outstanding(resolved: &[Option<u64>], through: u64) -> Vec<usize> {
    let mut owed: Vec<usize> = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= resolved@.len(),
            names_the_debt(owed@, resolved@, at as int, through),
        decreases resolved@.len() - at,
    ))]
    while at < resolved.len() {
        let stood = match resolved[at] {
            Some(first) => through < first,
            None => true,
        };
        if stood {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = owed@; }
            owed.push(at);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(owed@[owed@.len() - 1] == at);
                assert forall|other: usize| other < at + 1 && stands(#[trigger] resolved@[other as int], through)
                    implies owed@.contains(other) by {
                    if other != at {
                        assert(before.contains(other));
                        let place = choose|place: int| 0 <= place < before.len() && before[place] == other;
                        assert(owed@[place] == other);
                    }
                }
            }
        }
        at += 1;
    }
    owed
}
