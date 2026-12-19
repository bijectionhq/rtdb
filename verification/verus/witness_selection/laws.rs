use crate::production::premise_selected;
use vstd::prelude::*;

verus! {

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
