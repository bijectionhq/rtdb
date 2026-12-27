//! Ordered cuts and keeper lower bounds independently reach stable witness deadlines.
//! Only the keeper component answers the physical time question (X-7).
//!
//! Lean: `RTDB.Read.Changes.deadline_selection` states the two components, and the keeper's is
//! `Logkeeper.WitnessedTime.Witness.passed` on a floor-only witness (RTDB Link area `witness_selection`), the `past`
//! verdict of the one judgement (`Logkeeper.WitnessedTime.Ops.judge_past_iff`). The `witness_selection` Verus area mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: witness_selection = RTDB.Read.Changes.judgmentStamp
pub open spec fn deadline_selected_spec(ordered: i64, lower: Option<i64>, premise: i64) -> bool {
    match lower {
        Some(lo) => premise <= ordered || premise <= lo,
        None => premise <= ordered,
    }
}

// lean-link: witness_selection = Logkeeper.WitnessedTime.Witness.passed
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

/// Select the same prefix the held cut's non-folding judgment stamp reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == deadline_selected_spec(ordered, lower, premise)))]
pub fn deadline_selected(ordered: i64, lower: Option<i64>, premise: i64) -> bool {
    premise <= ordered || premise_selected(lower, premise)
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
