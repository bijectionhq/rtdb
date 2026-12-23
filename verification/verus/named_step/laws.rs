//! A consumer that gives up the stated loss goes on from a place where nothing is missing.

use crate::{named_step::Line, unwoken_step::Unwoken};
use vstd::prelude::*;

verus! {

/// NAMED-LINE-1: a consumer that passes the stated loss and asks again from the next version loses nothing more, and it gave
/// up no version that the line could name.
fn a_stated_loss_is_given_up_once(line: Line, first: u64, through: u64)
    requires through < u64::MAX,
{
    if let Some((last, _why)) = line.lost(first, through) {
        assert(forall|version: int| first <= version <= last ==> !#[trigger] line.names(version));
        let again = line.lost(last + 1, through);
        if again.is_some() {
            assert(!line.names(last + 1));
        }
        assert(again is None);
    }
}

/// NAMED-LINE-2: a lane that owes nothing goes on in steps, and over all of them it passed no event that wakes nobody. Where one
/// step was refused, a later floor lets the lane on no more, so the loss is told however long the lane waits.
fn a_lane_that_was_let_on_twice_passed_nothing(head: Unwoken<'_>, after: u64, between: u64, through: u64)
    requires after <= between <= through,
{
    let first = head.lets_on(after, between);
    let second = head.lets_on(between, through);
    let whole = head.lets_on(after, through);
    if first && second {
        assert forall|i: int| 0 <= i < head.events@.len() implies
            !(after < #[trigger] head.events@[i] && head.events@[i] <= through) by {}
        assert(whole);
    }
    if !first {
        if head.known_from <= after {
            let i = choose|i: int| 0 <= i < head.events@.len() && after < #[trigger] head.events@[i] && head.events@[i] <= between;
            assert(after < head.events@[i] && head.events@[i] <= through);
        }
        assert(!whole);
    }
}

}
