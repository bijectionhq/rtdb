//! Composition laws for the answers of a server, the groups of a series fold, the series budget and the end of a log.

use crate::{
    answers_w40_step::{Versions, met}, budget_step, messages_w40_step::accounted, series_axis::Method,
    series_query_w40_step::{Cell, reads}, settled_children_step,
};
use vstd::prelude::*;

verus! {

proof fn an_undone_head_fits_one_order(kept: bool, named: bool, other: bool)
    requires accounted(true, kept, named), accounted(true, kept, other),
    ensures named == other,
{
}

proof fn a_silent_page_checked_nothing<E, T>(expected: Option<E>, checks: bool)
    requires met::<E, T>(expected, checks, None) is Unasked,
    ensures expected is None || !checks,
{
}

proof fn told_epochs_are_compared_or_refused<E, T>(expected: Option<E>, checks: bool, told: T)
    ensures match expected {
        Some(e) => met(expected, checks, Some(told)) == Versions::Compare(e, told),
        None => met(expected, checks, Some(told)) is Broken,
    },
{
}

/// The order of two charges does not change what they come to, also past the range of the machine.
proof fn charges_come_in_any_order(held: int, one: int, other: int, most: int)
    requires 0 <= held <= most, 0 <= one, 0 <= other,
    ensures
        budget_step::capped(budget_step::capped(held + one, most) + other, most)
            == budget_step::capped(budget_step::capped(held + other, most) + one, most),
{
}

/// A value of more pages never has a smaller directory.
proof fn a_longer_value_costs_no_less(full: u64, longer: u64, rest: bool, most: int)
    requires full < longer,
    ensures
        budget_step::capped(128 + 96 * budget_step::pages(full, rest), most)
            <= budget_step::capped(128 + 96 * budget_step::pages(longer, false), most),
{
}

/// A database that an end names and nobody shows keeps the end unsettled.
proof fn a_successor_left_out_is_refused(shown: Seq<u128>, named: Seq<u128>, at: int, unsettled: bool)
    requires 0 <= at < named.len(), !shown.contains(named[at]),
    ensures settled_children_step::judged(settled_children_step::exact(shown, named), unsettled) is Misnamed,
{
    assert(!settled_children_step::exact(shown, named)) by {
        if settled_children_step::exact(shown, named) {
            assert(shown.contains(named[at]));
        }
    }
}

/// An end that names no successor waits for nobody.
proof fn an_end_without_successors_is_settled(shown: Seq<u128>, named: Seq<u128>)
    requires shown.len() == 0, named.len() == 0,
    ensures settled_children_step::judged(settled_children_step::exact(shown, named), false) is Settled,
{
}

proof fn a_forward_grid_reads_no_later_sample(at: int, gap: int, value: Cell, basis: int, before: Cell, after: Cell)
    requires reads(Method::Previous, at, gap, value, basis, before, after),
    ensures
        before matches Cell::At(t) ==> t <= at,
        after matches Cell::At(t) ==> t <= at,
{
}

proof fn no_sample_gives_no_number(method: Method, at: int, gap: int, value: Cell, basis: int)
    requires reads(method, at, gap, value, basis, Cell::Null, Cell::Null),
    ensures value is Null, basis == 0,
{
}

proof fn no_instant_is_told_of_twice(times: Seq<i64>, first: int, last: int)
    requires
        0 <= first < last < times.len(),
        forall|i: int| 0 < i < times.len() ==> times[i - 1] < #[trigger] times[i],
    ensures times[first] < times[last],
    decreases last - first,
{
    if first + 1 < last {
        no_instant_is_told_of_twice(times, first, last - 1);
    }
}

}
