//! When an index may become active, and from which cut on an active router serves.
//!
//! An index is activated only where some owner answered and no run lacks its section, so no read of it is refused at that
//! cut. A router that was activated above a cut was not decided there and serves nothing at it. The Verus area is
//! `section_activation`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The preparation admitted by the dialect's ordered declaration.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
// lean-link: section_activation
pub enum Preparation {
    MatchingLiveStage,
    TypedEvolutionWithoutStage,
    SqlDeclarationWithoutStage,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: section_activation = RTDB.Read.SectionHistory.covered
pub open spec fn covered_spec(owners: u32, missing: u64) -> bool {
    owners > 0 && missing == 0
}

// lean-link: section_activation = RTDB.Read.SectionHistory.activates
pub open spec fn activates_spec(preparation: Preparation, held: u64, missing: u64, owners: u32) -> bool {
    covered_spec(owners, missing) && match preparation {
        Preparation::MatchingLiveStage => true,
        Preparation::TypedEvolutionWithoutStage => false,
        Preparation::SqlDeclarationWithoutStage => held == 0,
    }
}

// lean-link: section_activation = RTDB.Read.SectionHistory.serves
pub open spec fn serves_spec(activated_at: Option<u64>, cut: u64) -> bool {
    match activated_at {
        Some(at) => at <= cut,
        None => false,
    }
}

}

/// Whether every owner answered and none misses a section. An answer of no owner covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covered_spec(owners, missing)))]
pub fn covered(owners: u32, missing: u64) -> bool { owners > 0 && missing == 0 }

/// Whether an index with this preparation and coverage becomes active.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == activates_spec(preparation, held, missing, owners)))]
pub fn activates(preparation: Preparation, held: u64, missing: u64, owners: u32) -> bool {
    covered(owners, missing) && match preparation {
        Preparation::MatchingLiveStage => true,
        Preparation::TypedEvolutionWithoutStage => false,
        Preparation::SqlDeclarationWithoutStage => held == 0,
    }
}

/// Whether a router that is active since `activated_at` serves a read at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == serves_spec(activated_at, cut)))]
pub fn serves(activated_at: Option<u64>, cut: u64) -> bool {
    match activated_at {
        Some(at) => at <= cut,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_router_serves_from_its_activation_on() {
        assert!(!serves(Some(8), 7) && serves(Some(8), 8) && serves(Some(8), 9));
        assert!(!serves(None, u64::MAX));
    }
}
