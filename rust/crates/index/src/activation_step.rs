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

// lean-link: section_activation = RTDB.Read.SectionHistory.takesOver
pub open spec fn takes_over_spec(held: Option<u64>, offered: Option<u64>, cut: u64) -> bool {
    serves_spec(offered, cut) && match held {
        Some(old) => match offered {
            Some(at) => old < at,
            None => false,
        },
        None => true,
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

/// Whether a router of one place takes the place of the router `held` so far, for a read at `cut`. The newest that serves
/// is chosen. Of two with one activation the first offered stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes_over_spec(held, offered, cut)))]
pub fn takes_over(held: Option<u64>, offered: Option<u64>, cut: u64) -> bool {
    serves(offered, cut) && match (held, offered) {
        (Some(old), Some(at)) => old < at,
        (None, _) => true,
        (Some(_), None) => false,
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

    #[test]
    fn the_newest_router_at_the_cut_is_chosen_and_a_tie_keeps_the_first() {
        assert!(takes_over(None, Some(5), 8) && takes_over(Some(5), Some(8), 8));
        assert!(!takes_over(Some(8), Some(5), 8) && !takes_over(Some(5), Some(5), 8));
        assert!(!takes_over(None, Some(9), 8) && !takes_over(Some(5), Some(9), 8) && !takes_over(None, None, 8));
    }
}
