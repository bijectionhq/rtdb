//! Passive admission rules shared by typed and SQL index declarations.

use serde::{Deserialize, Serialize};

use crate::activation_step;

/// Counts observed for a projection at the caller's selected cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectionCoverage {
    pub held: u64,
    pub missing: u64,
    pub owners: u32,
}

impl SectionCoverage {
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
