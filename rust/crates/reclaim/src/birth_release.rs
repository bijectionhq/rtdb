//! When a disposed leaf may release its incoming birth reference although its retirement records still name objects that
//! another member reads.
//!
//! The Verus area `birth_release` proves the rule, and the link area of the same name binds it to Lean
//! `RTDB.Erase.ReverseBirth.BirthReleaseCheck.ready`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `certified` says that the disposal of the leaf is certified, `held` that its lineage has holds, `pending` that an answer
/// of the registry is owed, and `born` that the birth reference is still there.
// lean-link: birth_release = RTDB.Erase.ReverseBirth.BirthReleaseCheck.ready
pub open spec fn releasable(certified: bool, held: bool, pending: bool, born: bool) -> bool {
    certified && !held && !pending && born
}

} // verus!

/// What the release of a disposed leaf rests on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct BirthReleaseCheck {
    pub certified_disposal: bool,
    pub has_lineage_holds: bool,
    pub has_pending_registry: bool,
    pub has_incoming_birth: bool,
    pub kept_answered_by_owner: bool,
}

impl BirthReleaseCheck {
    /// Whether the leaf may ask the owner of its birth catalog for the objects that it kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == releasable(self.certified_disposal, self.has_lineage_holds, self.has_pending_registry, self.has_incoming_birth),
    ))]
    pub fn may_check_kept(self) -> bool {
        self.certified_disposal && !self.has_lineage_holds && !self.has_pending_registry && self.has_incoming_birth
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (releasable(self.certified_disposal, self.has_lineage_holds, self.has_pending_registry, self.has_incoming_birth)
            && self.kept_answered_by_owner),
    ))]
    pub fn ready(self) -> bool {
        self.may_check_kept() && self.kept_answered_by_owner
    }
}
