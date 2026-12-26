//! Composition laws for the decisions used by the three production callers.

use vstd::prelude::*;

verus! {

/// An index that stops after so many rows always knows in which order they are the first.
proof fn no_bound_reaches_an_input_without_an_order(operator: Operator, page: Option<usize>, wanted: Option<usize>)
    requires rows_of(operator, page, wanted) is Some,
    ensures !(order_of(operator) is Unordered),
{
}

/// A projection between a page and a scan changes neither how many rows the page wants nor that they are ordered.
proof fn a_projection_hands_on_the_page(page: Option<usize>, own: Option<usize>, wanted: Option<usize>)
    ensures
        rows_of(Operator::Computes, own, rows_of(Operator::Page, page, wanted)) == page,
        order_of(Operator::Computes) is Translated,
{
}

/// No operator above a filter lets an index beneath it stop early.
proof fn a_filter_forgets_every_bound(above: Operator, page: Option<usize>, own: Option<usize>, wanted: Option<usize>)
    ensures rows_of(Operator::Filter, own, rows_of(above, page, wanted)) is None,
{
}

/// Where an origin is told but not read, no answer to it would have saved the row.
proof fn an_origin_that_is_not_read_decides_nothing(same_version: bool, put: bool, same_origin: Option<bool>)
    requires !gather_step::is_resolved(same_version, put, None),
    ensures !gather_step::is_resolved(same_version, put, same_origin),
{
}

/// A gathering of more rows never charges less.
proof fn more_rows_charge_no_less(rows: int, more: int)
    requires rows <= more,
    ensures gather_step::workspace(rows) <= gather_step::workspace(more),
{
}

/// However many objects are damaged, the memory never passes its limit, and it holds the one that was told last.
proof fn the_memory_stays_within_its_limit(told: bool, held: int, limit: int)
    requires 0 < limit, 0 <= held <= limit,
    ensures
        0 <= damaged_step::remembered(damaged_step::step_for(told, held, limit), held) <= limit,
        !told ==> damaged_step::remembered(damaged_step::step_for(told, held, limit), held) >= 1,
{
}

}
