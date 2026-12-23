use crate::production::{Edit, Held, PlaceStep, Written, fits, needs_every_row, step};
use vstd::prelude::*;

verus! {

/// LAW: a replay that holds what the author held takes the change that the author recorded.
pub fn a_replay_takes_what_the_author_recorded(at: Written) {
    match step(at) {
        PlaceStep::Advance => { let taken = fits(Edit::Advance, at.held); assert(taken); }
        PlaceStep::Count => { let taken = fits(Edit::Count, at.held); assert(taken); }
        _ => {}
    }
}

/// LAW: no head takes both changes, so a place is not counted again over counts that it holds.
pub fn no_head_takes_both_changes(held: Held) {
    let moved = fits(Edit::Advance, held);
    let counted = fits(Edit::Count, held);
    assert(!(moved && counted));
}

/// LAW: a place is counted only where every row was asked for, one owner holds all of it, and no erase corrects it.
pub fn a_count_has_every_row(at: Written, due: bool) {
    let asked = needs_every_row(at.held, due);
    if let PlaceStep::Count = step(at) {
        assert(asked && !at.shared && !at.joins && !at.retiring);
    }
}

}
