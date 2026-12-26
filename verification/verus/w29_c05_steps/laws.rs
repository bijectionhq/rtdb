//! Composition laws for the decisions on route pages, fork receipts and retention walks.

use crate::{admission_w29_step as told, retention_w29_step as retention, routes_w29_step as routes};
use vstd::prelude::*;

verus! {

/// A listing that names a closed pool and a draining one at once contradicts itself.
proof fn no_page_marks_its_pool_twice(closed: usize, draining: usize, first: bool)
    requires closed > 0, draining > 0,
    ensures routes::marked(closed, draining, first) is None,
{
}

/// A later page that is taken says nothing of the pool, so it cannot undo what the first one said.
proof fn a_later_page_marks_nothing(closed: usize, draining: usize)
    ensures routes::marked(closed, draining, false) matches Some(mark) ==> mark is Unmarked,
{
}

/// The page that begins a listing is a page that a token of that listing resumes.
proof fn a_listing_goes_on_where_it_began(position: u64, other: u64)
    ensures
        routes::resumes(None, position),
        routes::resumes(Some((position, false)), position),
        routes::resumes(Some((other, false)), position) ==> other == position,
{
}

/// The source reserves a move and gives it up, and the destination admits it and drops it.
proof fn each_end_tells_its_own_steps()
    ensures
        !routes::at_destination(routes::MoveStep::Reserved),
        !routes::at_destination(routes::MoveStep::Cancelled),
        routes::at_destination(routes::MoveStep::Admitted),
        routes::at_destination(routes::MoveStep::Aborted),
{
}

/// Neither the outcome nor the plan of another request is ever told.
proof fn a_receipt_of_another_request_tells_only_a_conflict<O, D>(outcome: Option<O>, planned: Option<D>)
    ensures told::says(Some((false, outcome, planned))) is Conflicts,
{
}

/// The receipt that tells an outcome holds it for the same request.
proof fn a_told_outcome_was_recorded<O, D>(same: bool, recorded: Option<O>, planned: Option<D>, outcome: O)
    requires told::says(Some((same, recorded, planned))) == told::ReceiptSays::<O, D>::Done(outcome),
    ensures same, recorded == Some(outcome),
{
}

/// A cut that a restore undid neither raises the floor nor ends the walk, whatever its time says.
proof fn an_undone_cut_decides_nothing(one: Option<bool>, other: Option<bool>)
    ensures
        retention::walks(true, one) is Skips,
        retention::walks(true, one) == retention::walks(true, other),
{
}

}
