//! Composition laws for the binding points of an owner, for replayed positions and for the history that an adoption shares.

use crate::{adoption_w35_step, key_tables_w35_step, probe::{BindingIntent, BindingState}, ranked_w35_step};
use crate::verdict::{after, decided, takes, BindingDecision, BindingPoint, BindingRefusal, PointWrite, Standing};
use vstd::prelude::*;

verus! {

/// Only a proposal binds a unit where nothing stands, and it creates the unit that it names.
proof fn a_vacant_point_takes_only_a_proposal(
    point: BindingPoint, intent: BindingIntent, out: Result<BindingDecision, BindingRefusal>,
)
    requires decided(point, intent, BindingState::Vacant, out), out is Ok,
    ensures intent is Propose, out->Ok_0 == BindingDecision::Create(intent.names_unit()),
{
}

/// Once a unit is created at a point, a later carrier that names it as an existing one finds it there.
proof fn a_created_unit_is_found_by_the_next_carrier(
    point: BindingPoint, intent: BindingIntent, out: Result<BindingDecision, BindingRefusal>,
)
    requires decided(point, intent, BindingState::Vacant, out), out is Ok,
    ensures takes(point, BindingIntent::Existing(intent.names_unit()), BindingState::Live(intent.names_unit())),
{
}

/// No unit takes the place of another live one.
proof fn a_live_unit_is_never_replaced(
    point: BindingPoint, intent: BindingIntent, state: BindingState, out: Result<BindingDecision, BindingRefusal>,
)
    requires decided(point, intent, state, out), state matches BindingState::Live(live) && live != intent.names_unit(),
    ensures out is Err,
{
}

/// A write that is applied again changes nothing more at its point.
proof fn a_repeated_write_changes_nothing(write: PointWrite, before: Standing)
    ensures after(write, after(write, before)) == after(write, before),
{
}

/// A version that names its own position keeps it, whatever transaction its event names.
proof fn a_version_keeps_its_own_position(position: u64, first: Option<i64>, second: Option<i64>)
    ensures ranked_w35_step::position_of(Some(position), first) == ranked_w35_step::position_of(Some(position), second),
{
}

/// The latest of two shared cuts is no earlier than either of them, in whichever order they are read.
fn the_latest_cut_covers_both(first: u64, second: u64) {
    let forth = adoption_w35_step::later_cut(adoption_w35_step::later_cut(None, first), second);
    let back = adoption_w35_step::later_cut(adoption_w35_step::later_cut(None, second), first);
    assert(forth == back);
    assert(forth->Some_0 >= first && forth->Some_0 >= second);
}

/// A rewrite that parts its rows by date has no dated output that takes the entries of no other one.
fn a_partitioned_rewrite_has_no_dated_primary(recorded: Option<usize>, carries: bool) {
    let primary = key_tables_w35_step::primary_date(false, recorded);
    let target = key_tables_w35_step::carry_target(primary, carries);
    assert(target is None);
}

}
