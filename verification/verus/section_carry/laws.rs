use crate::production::{carries, held_sum, keeps_entry, none_lacks, run_to_store};
use vstd::prelude::*;

verus! {

/// LAW: under a mask that closes a unit, a merge carries no key that holds content without naming its units.
pub fn a_closing_mask_carries_no_content(maintained: bool, masked: bool, generation: u64, dropped_below: Option<u64>) {
    let out = carries(maintained, masked, true, false, generation, dropped_below);
    assert(!out);
}

/// LAW: a key that the merge derives again, or whose router the mask retires, takes nothing from the inputs.
pub fn a_derived_or_masked_key_is_not_carried(closes: bool, occupancy: bool, generation: u64, dropped_below: Option<u64>) {
    let derived = carries(true, false, closes, occupancy, generation, dropped_below);
    let masked = carries(false, true, closes, occupancy, generation, dropped_below);
    assert(!derived && !masked);
}

/// LAW: a key is left behind only for one of these reasons. Its rows would otherwise need a repair.
pub fn a_key_is_left_for_a_reason(maintained: bool, masked: bool, closes: bool, occupancy: bool, generation: u64, below: u64) {
    let out = carries(maintained, masked, closes, occupancy, generation, Some(below));
    if !out {
        assert(maintained || masked || (closes && !occupancy) || (!occupancy && generation < below));
    }
}

/// LAW: no carried entry names an erased version, and an entry is dropped only for an erase.
pub fn a_kept_entry_names_no_erased_version(erased: bool, closed: bool) {
    let out = keeps_entry(erased, closed);
    if out { assert(!erased); } else { assert(erased || closed); }
}

/// LAW: one input that lacks the section leaves the key, wherever it stands among the inputs.
pub fn one_lacking_input_leaves_the_key(lacks: &[bool], at: usize)
    requires at < lacks@.len(), lacks@[at as int],
{
    let out = none_lacks(lacks);
    assert(!out);
}

proof fn a_released_run_lowers_the_sum(held: Seq<u64>, place: int)
    requires 0 <= place < held.len(),
    ensures held_sum(held.update(place, 0)) == held_sum(held) - held[place],
    decreases held.len(),
{
    reveal(held_sum);
    let after = held.update(place, 0);
    if place == held.len() - 1 {
        assert(after.drop_last() =~= held.drop_last());
    } else {
        a_released_run_lowers_the_sum(held.drop_last(), place);
        assert(after.drop_last() =~= held.drop_last().update(place, 0));
    }
}

/// LAW: a merge that stores the run it is told to, and asks again, comes to an end, and then it holds no more than the limit.
pub fn storing_runs_ends_within_the_limit(held: Vec<u64>, limit: u64) -> (left: Vec<u64>)
    ensures held_sum(left@) <= limit,
{
    let mut held = held;
    proof { a_sum_is_not_negative(held@); }
    loop
        invariant held_sum(held@) >= 0,
        ensures held_sum(held@) <= limit,
        decreases held_sum(held@),
    {
        match run_to_store(held.as_slice(), limit) {
            None => { break; }
            Some(place) => {
                proof { a_released_run_lowers_the_sum(held@, place as int); }
                held.set(place, 0);
                proof { a_sum_is_not_negative(held@); }
            }
        }
    }
    held
}

proof fn a_sum_is_not_negative(held: Seq<u64>)
    ensures held_sum(held) >= 0,
    decreases held.len(),
{
    reveal(held_sum);
    if held.len() > 0 { a_sum_is_not_negative(held.drop_last()); }
}

}
