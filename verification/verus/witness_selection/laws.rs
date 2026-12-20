use crate::production::{deadline_selected, premise_selected};
use vstd::prelude::*;

verus! {

pub fn ordered_progress_without_a_keeper(ordered: i64, premise: i64) {
    let selected = deadline_selected(ordered, None, premise);
    assert(selected == (premise <= ordered));
}

pub fn selection_is_a_prefix(ordered: i64, lower: Option<i64>, first: i64, later: i64)
    requires first <= later,
{
    let earlier = deadline_selected(ordered, lower, first);
    let selected = deadline_selected(ordered, lower, later);
    assert(selected ==> earlier);
}

// LAW T6: no keeper answer selects no premise; the node clock never stands in for it.
pub fn silence_selects_nothing(premise: i64) {
    let out = premise_selected(None, premise);
    assert(!out);
}

// LAW T6: a higher keeper floor selects every premise a lower one selected.
pub fn a_later_floor_keeps_the_selection(lo: i64, later: i64, premise: i64)
    requires lo <= later, premise <= lo,
{
    let before = premise_selected(Some(lo), premise);
    let after = premise_selected(Some(later), premise);
    assert(before && after);
}

// A premise past the floor waits for a later round.
pub fn an_unpassed_premise_waits(lo: i64, premise: i64)
    requires lo < premise,
{
    let out = premise_selected(Some(lo), premise);
    assert(!out);
}

}
