//! Passive admission rules shared by typed and SQL index declarations.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::activation_step;

/// Counts observed for a projection at the caller's selected cut.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct SectionCoverage {
    pub held: u64,
    pub missing: u64,
    pub owners: u32,
}

impl SectionCoverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == activation_step::covered_spec(self.owners, self.missing),
    ))]
    pub fn complete(self) -> bool { activation_step::covered(self.owners, self.missing) }
}

#[test]
fn activation_requires_an_owner_and_every_section() {
    let empty = SectionCoverage { held: 0, missing: 0, owners: 1 };
    assert!(empty.complete());
    assert!((SectionCoverage { held: 2, ..empty }).complete());
    assert!(!(SectionCoverage { missing: 1, ..empty }).complete());
    assert!(!(SectionCoverage { owners: 0, ..empty }).complete());
}
