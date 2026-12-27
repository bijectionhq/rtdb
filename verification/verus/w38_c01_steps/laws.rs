//! What the decisions on one pool promise together, over its admission, its closing and its place in the roster.

use vstd::prelude::*;

verus! {

/// A row opens only after its probe answered.
proof fn only_an_answered_probe_opens_a_row(step: AdmitStep, took: bool)
    ensures admit_turn_spec(step, took) == AdmitTurn::Next(AdmitStep::Open) <==> took && step is Probe,
{
}

/// An admission whose steps all take is over after the third one.
proof fn three_steps_admit_a_pool()
    ensures
        admit_turn_spec(AdmitStep::Admit, true) == AdmitTurn::Next(AdmitStep::Probe),
        admit_turn_spec(AdmitStep::Probe, true) == AdmitTurn::Next(AdmitStep::Open),
        admit_turn_spec(AdmitStep::Open, true) is Admitted,
{
}

/// An order against the row of another pool neither drains nor retires anything.
proof fn a_foreign_row_ends_both_orders(row: Row, marked: bool, routes: bool)
    requires !row.same_pool,
    ensures
        close_turn_spec(Some(row), marked, routes) is Malformed,
        retire_turn_spec(Some(row)) is Malformed,
{
}

/// A pool that its register has marked never advertises capacity again, and no Close drains it anew.
proof fn a_mark_is_permanent(state: PoolState, row: Option<Row>, reported_empty: bool, routes: bool)
    ensures
        !(report_spec(state, true, reported_empty) is Envelope),
        !(close_turn_spec(row, true, routes) is Drain),
{
}

/// A marked pool owes nothing more only once its row is closed and Control knows that it is empty.
proof fn a_marked_pool_rests_only_closed_and_empty(state: PoolState, reported_empty: bool)
    ensures report_spec(state, true, reported_empty) is Nothing <==> state is Closed && reported_empty,
{
}

/// A pool that takes new databases serves the ones that it has.
proof fn a_placing_pool_serves(same_class: bool, stage: PoolState)
    requires same_class && stage is Open,
    ensures roster_serves_spec(CharterEntry::Live { serves: same_class && stage_serves_spec(stage) }, false),
{
}

/// The removal of a pool outlasts its commission.
proof fn a_removed_pool_stays_removed(commissioned: bool)
    ensures !roster_serves_spec(CharterEntry::Removed, commissioned),
{
}

pub open spec fn flipped(order: BirthOrder) -> BirthOrder {
    match order {
        BirthOrder::First => BirthOrder::Second,
        BirthOrder::Second => BirthOrder::First,
        BirthOrder::Tie => BirthOrder::Tie,
    }
}

/// Two pools have one order, whichever of them is asked about first.
proof fn the_order_of_births_is_antisymmetric(one_open: bool, one: u64, other_open: bool, other: u64)
    ensures
        birth_order_spec(other_open, other, one_open, one) == flipped(birth_order_spec(one_open, one, other_open, other)),
{
}

/// So a sort by it has one answer.
proof fn the_order_of_births_is_transitive(a_open: bool, a: u64, b_open: bool, b: u64, c_open: bool, c: u64)
    requires
        birth_order_spec(a_open, a, b_open, b) is First,
        birth_order_spec(b_open, b, c_open, c) is First,
    ensures birth_order_spec(a_open, a, c_open, c) is First,
{
}

}
