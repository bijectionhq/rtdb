#![allow(unexpected_cfgs)]
//! What the effects of a write do, as far as the rights of the write depend on it.
//!
//! An effect erases or it writes, and a write does all that an effect of either branch does. Which branch applies is
//! known only at the decision, so the rights are asked for both.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one effect does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: write_rights
pub enum Does {
    /// It removes rows from the history.
    Erases,
    /// It puts or deletes rows, or changes the catalog.
    Writes,
}

/// What a set of effects does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: write_rights
pub struct EffectUse {
    pub erases: bool,
    pub writes: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: write_rights = RTDB.Transaction.WriteRights.grown
pub open spec fn grown(used: EffectUse, does: Does) -> EffectUse {
    EffectUse { erases: used.erases || does is Erases, writes: used.writes || does is Writes }
}

// lean-link: write_rights = RTDB.Transaction.WriteRights.joined
pub open spec fn joined(first: EffectUse, second: EffectUse) -> EffectUse {
    EffectUse { erases: first.erases || second.erases, writes: first.writes || second.writes }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EffectUse {
    /// What the effects do with one more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == grown(self, does)))]
    pub fn with(self, does: Does) -> Self {
        match does {
            Does::Erases => Self { erases: true, writes: self.writes },
            Does::Writes => Self { erases: self.erases, writes: true },
        }
    }

    /// What two branches do together.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(self, other)))]
    pub fn and(self, other: Self) -> Self {
        Self { erases: self.erases || other.erases, writes: self.writes || other.writes }
    }
}
