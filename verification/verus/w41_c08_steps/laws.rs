//! Composition laws for the decisions of re-armed items, embedded queries, exact pages, first changes and continued losses.

use crate::{
    due_queue_w41_step::{self, Slot}, embedded_w41_step, query_w41_step, rows_w41_step, seats_w41_step::{self, Birth},
};
use vstd::prelude::*;

verus! {

/// Two arms that bring an item forward leave the same deadline in either order, and it is no later than any of the three.
proof fn arms_keep_the_earliest_deadline(held: Slot, one: i64, other: i64, waits: Option<i64>)
    ensures
        due_queue_w41_step::turned(true, due_queue_w41_step::turned(true, held, one, waits), other, waits).deadline
            == due_queue_w41_step::turned(true, due_queue_w41_step::turned(true, held, other, waits), one, waits).deadline,
        due_queue_w41_step::turned(true, due_queue_w41_step::turned(true, held, one, waits), other, waits).deadline <= held.deadline,
        due_queue_w41_step::turned(true, due_queue_w41_step::turned(true, held, one, waits), other, waits).deadline <= one,
        due_queue_w41_step::turned(true, due_queue_w41_step::turned(true, held, one, waits), other, waits).deadline <= other,
{
}

/// A renewal between two arms changes nothing of what they leave.
proof fn a_renewal_is_passed_over(forward: bool, held: Slot, at: i64, waits: Option<i64>, asked: i64, other: Option<i64>)
    ensures
        due_queue_w41_step::turned(forward, due_queue_w41_step::turned(false, held, asked, other), at, waits)
            == due_queue_w41_step::turned(forward, held, at, waits),
{
}

/// A function without parameters is still a function.
proof fn an_empty_function_has_an_arity<T>(parameters: &[T])
    requires parameters@.len() == 0,
    ensures
        embedded_w41_step::counted(Some(parameters)) == Some(0usize),
        embedded_w41_step::counted::<T>(None) != Some(0usize),
{
}

/// A request that is an exact page is none once it names one more place, or a family, or lies over staged edits.
proof fn an_exact_page_has_one_form(places: usize, families: usize, staged: bool, section: bool)
    requires query_w41_step::exact_page(places, families, staged, section),
    ensures
        forall|more: usize| #[trigger] query_w41_step::exact_page(more, families, staged, section) ==> more == places,
        !query_w41_step::exact_page(places, 1, staged, section),
        !query_w41_step::exact_page(places, families, true, section),
        !query_w41_step::exact_page(places, families, staged, true),
{
}

/// The first of several changes is one position, in whatever order they are met.
proof fn the_first_change_has_no_order(one: Option<u64>, two: Option<u64>, three: Option<u64>)
    ensures
        rows_w41_step::first(one, two) == rows_w41_step::first(two, one),
        rows_w41_step::first(rows_w41_step::first(one, two), three) == rows_w41_step::first(one, rows_w41_step::first(two, three)),
        rows_w41_step::first(one, None) == one,
        rows_w41_step::first(one, one) == one,
{
}

/// The first change is at or before each one that happened.
proof fn no_change_precedes_the_first(one: u64, other: Option<u64>)
    ensures
        rows_w41_step::first(Some(one), other) is Some,
        rows_w41_step::first(Some(one), other)->Some_0 <= one,
        rows_w41_step::first(other, Some(one))->Some_0 <= one,
{
}

/// A fork at a declared loss always continues the lost database. Another fork, and a database whose birth is over, continue none.
proof fn only_a_loss_is_continued<T>(lost: T)
    ensures
        seats_w41_step::continued(Birth::LossFork(lost)) == Some(lost),
        seats_w41_step::continued(Birth::Empty(Some(lost))) == seats_w41_step::continued(Birth::Imported(Some(lost))),
        seats_w41_step::continued(Birth::<T>::Fork) is None,
        seats_w41_step::continued(Birth::<T>::Grown) is None,
{
}

}
