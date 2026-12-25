//! When an index may become active, from which cut on an active router serves, and which erase takes the model of a router.
//!
//! An index is activated only where some owner answered and no run lacks its section, so no read of it is refused at that
//! cut. A router that was activated above a cut was not decided there and serves nothing at it.
//!
//! A learned model holds values of the rows that trained it, and does not say which rows these were. So an erase of a row
//! takes each model that the row can have trained. The Verus area is `section_activation`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The preparation admitted by the dialect's ordered declaration.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

// lean-link: section_activation = RTDB.Read.SectionHistory.takesModel
pub open spec fn takes_model_spec(trained_by_closed_unit: bool, table_lost_a_row: bool, same_generation: bool, same_place: bool) -> bool {
    trained_by_closed_unit || (table_lost_a_row && !(same_generation && !same_place))
}

// lean-link: section_activation = RTDB.Read.SectionHistory.outlivesRows
pub open spec fn outlives_rows_spec(staged_at: u64, raised: u64, reached: u64, changed: bool) -> bool {
    changed && (staged_at < raised || staged_at < reached)
}

// lean-link: section_activation = RTDB.Read.SectionHistory.trainsAgain
pub open spec fn trains_again_spec(now: i64, taken_at: Option<i64>, pause: u32) -> bool {
    match taken_at {
        Some(at) => (now as int) >= (pause as int) && (now as int) - (pause as int) >= (at as int),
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

/// Whether an erase takes a learned model: a unit that it closes trained the model, or it takes a row of the table whole that
/// can have been a sample. A row at another place was none, unless the model is of an earlier definition of the table, which
/// may have placed the row elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes_model_spec(trained_by_closed_unit, table_lost_a_row, same_generation, same_place)))]
pub fn takes_model(trained_by_closed_unit: bool, table_lost_a_row: bool, same_generation: bool, same_place: bool) -> bool {
    trained_by_closed_unit || (table_lost_a_row && (!same_generation || same_place))
}

/// Whether a model staged at `staged_at` can hold a row whose bytes the history no longer keeps. It keeps none below either of
/// two versions: `raised`, where an operator raised the floor to, and `reached`, the first version at or after the time that
/// the floor follows the window to. `changed` says that the table was written since, or is gone. A deleted or an expired row
/// leaves the history once a floor reaches its removal, which is a write after the stage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == outlives_rows_spec(staged_at, raised, reached, changed)))]
pub fn outlives_rows(staged_at: u64, raised: u64, reached: u64, changed: bool) -> bool {
    changed && (staged_at < raised || staged_at < reached)
}

/// Whether a place is trained at `now`, where an erase took its last model at `taken_at`. A run of erases takes one model and
/// not one for each erase, because no new model is trained within `pause` microseconds of the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == trains_again_spec(now, taken_at, pause)))]
pub fn trains_again(now: i64, taken_at: Option<i64>, pause: u32) -> bool {
    match taken_at {
        Some(at) => now >= pause as i64 && now - pause as i64 >= at,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_erase_takes_each_model_that_its_rows_can_have_trained() {
        assert!(takes_model(true, false, true, false), "the unit trained it");
        assert!(takes_model(false, true, true, true) && takes_model(false, true, false, false));
        assert!(!takes_model(false, true, true, false), "the row lay at another place");
        assert!(!takes_model(false, false, true, true) && !takes_model(false, false, false, false), "a row of another table");
    }

    #[test]
    fn a_model_goes_once_the_floor_has_passed_it_and_its_table_changed() {
        for (raised, reached) in [(8, 0), (0, 8), (8, 3), (3, 8)] {
            assert!(outlives_rows(7, raised, reached, true) && !outlives_rows(8, raised, reached, true));
            assert!(!outlives_rows(7, raised, reached, false));
        }
    }

    #[test]
    fn a_place_trains_again_once_the_pause_after_an_erase_is_over() {
        assert!(trains_again(0, None, 10) && trains_again(15, Some(5), 10));
        assert!(!trains_again(14, Some(5), 10) && !trains_again(5, Some(-20), 10) && !trains_again(4, Some(5), 0));
    }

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
