//! Which stable witness premises a hosted feed judges in a round: exactly those the keeper-witnessed lower bound has
//! passed (X-7). The node clock never selects a premise; it only schedules the next round.
//!
//! Lean: `Logkeeper.WitnessedTime.Witness.passed` on a floor-only witness (RTDB Link area `witness_selection`).
//! Bijection proves this selection is the `Past` verdict of its one judgement
//! (`Bijection.Laws.Boundary.Time.selected_iff_past`). The `witness_selection` Verus area mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn premise_selected_spec(lower: Option<i64>, premise: i64) -> bool {
    match lower {
        Some(lo) => premise <= lo,
        None => false,
    }
}

}

/// Whether the keeper lower bound `lower` (`None`: no keeper answered) has passed `premise`, both in Store time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == premise_selected_spec(lower, premise)))]
pub fn premise_selected(lower: Option<i64>, premise: i64) -> bool {
    match lower {
        Some(lo) => premise <= lo,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_keeper_floor_at_or_past_the_premise_selects_it() {
        assert!(!premise_selected(None, 10));
        assert!(!premise_selected(Some(9), 10));
        assert!(premise_selected(Some(10), 10));
    }
}
