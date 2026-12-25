//! The versions of the two registers that a pool admits chains under.
//!
//! The Verus area `capability_chain` checks this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The versions of what one pool's nodes admit under: the cell's grant root set and the pool signer's activation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RootVersions {
    pub cell: u64,
    pub signer: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl RootVersions {
    pub open spec fn reaches(self, required: Self) -> bool { self.cell >= required.cell && self.signer >= required.signer }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootVersions {
    /// Whether these versions are at or past `required` in both parts.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reaches(required)))]
    pub fn reach(self, required: Self) -> bool {
        self.cell >= required.cell && self.signer >= required.signer
    }

    /// The least versions that reach both `self` and `other`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|seen: Self| #[trigger] seen.reaches(out) <==> seen.reaches(self) && seen.reaches(other),
    ))]
    pub fn join(self, other: Self) -> Self {
        Self {
            cell: if self.cell >= other.cell { self.cell } else { other.cell },
            signer: if self.signer >= other.signer { self.signer } else { other.signer },
        }
    }

    /// The least versions at which a root of the named kind at `version` can be observed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            is_pool_signer ==> (out.cell == 0 && out.signer == version),
            !is_pool_signer ==> (out.cell == version && out.signer == 0),
    ))]
    pub(crate) fn of_root(is_pool_signer: bool, version: u64) -> Self {
        if is_pool_signer {
            Self { cell: 0, signer: version }
        } else {
            Self { cell: version, signer: 0 }
        }
    }
}

/// The version that a rotated root had before, and whether it had the same rule then.
#[derive(Clone, Copy)]
pub(super) struct Before {
    pub(super) version: u64,
    pub(super) same_rule: bool,
}

/// Whether a root installed at `version` may stand in a set at version `set`. Only a set that has reached that version holds
/// it, and a rotation came from an earlier version under another rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < version <= set && match rotated_from {
        Some(prior) => 0 < prior.version < version && !prior.same_rule,
        None => true,
    }),
))]
pub(super) fn root_stands(version: u64, set: u64, rotated_from: Option<Before>) -> bool {
    version > 0 && version <= set && match rotated_from {
        Some(prior) => prior.version > 0 && prior.version < version && !prior.same_rule,
        None => true,
    }
}
