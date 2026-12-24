use crate::production::{Asked, Edit, Held, PlaceStep, Rows, Written, fits, needs_every_row, rows_to_read, step};
use vstd::prelude::*;

verus! {

/// LAW: a replay that holds what the author held takes the change that the author recorded.
pub(crate) fn a_replay_takes_what_the_author_recorded(at: Written) {
    match step(at) {
        PlaceStep::Advance => { let taken = fits(Edit::Advance, at.held); assert(taken); }
        PlaceStep::Count => { let taken = fits(Edit::Count, at.held); assert(taken); }
        _ => {}
    }
}

/// LAW: no head takes both changes, so a place is not counted again over counts that it holds.
pub(crate) fn no_head_takes_both_changes(held: Held) {
    let moved = fits(Edit::Advance, held);
    let counted = fits(Edit::Count, held);
    assert(!(moved && counted));
}

/// LAW: the rows of a place that a record counts were read before it is applied, where the prefetch and the step see the same
/// counts, or the record forgets them.
pub(crate) fn what_is_counted_was_read(asked: Asked, at: Written)
    requires !asked.told, asked.retiring == at.retiring, !asked.forgets ==> asked.held == at.held,
{
    let read = rows_to_read(asked);
    if let PlaceStep::Count = step(at) { assert(read is All); }
}

/// LAW: a place is counted only where every row was asked for, one owner holds all of it, and no erase corrects it.
pub(crate) fn a_count_has_every_row(at: Written, due: bool) {
    let asked = needs_every_row(at.held, due);
    if let PlaceStep::Count = step(at) {
        assert(asked && !at.shared && !at.joins && !at.retiring);
    }
}

}
