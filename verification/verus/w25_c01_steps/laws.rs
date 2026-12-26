//! What the decisions of the six production callers hold together.

use crate::clock_step::{Control, code};
use crate::counter_step::{in_time, position_after, stands};
use crate::principal_revocations_step::{addition, before, preserves, same_front};
use crate::removals::{Step, Told, tells, then};
use vstd::prelude::*;

verus! {

/// No two controls share a code, so a record of one kind is never replayed as another.
proof fn a_code_names_one_control(one: Control, other: Control)
    requires code(one) == code(other),
    ensures one == other,
{
}

/// Equality admits a repeat, but only the first observation produces a row for the edit.
fn only_the_first_observation_adds_a_row(held: u64, seen: u64) {
    let missing = preserves(None);
    let unchanged = preserves(Some(seen == held));
    let repeat = addition(Some(held), seen);
    let first = addition(None, seen);
    assert(!missing);
    assert(unchanged <==> seen == held);
    assert(repeat is None);
    assert(first == Some(seen));
}

/// Rows that climb hold no principal twice.
proof fn no_principal_stands_before_itself(principal: Seq<u8>)
    ensures !before(principal, principal),
{
}

/// Rows whose neighbours climb are in order as a whole.
proof fn the_order_of_principals_passes_on(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires before(a, b), before(b, c),
    ensures before(a, c),
{
    let i = choose|i: int| 0 <= i < 32 && #[trigger] same_front(a, b, i) && a[i] < b[i];
    let j = choose|j: int| 0 <= j < 32 && #[trigger] same_front(b, c, j) && b[j] < c[j];
    let at = if i <= j { i } else { j };
    assert forall|k: int| 0 <= k < at implies #[trigger] a[k] == c[k] by {
        assert(a[k] == b[k]);
        assert(b[k] == c[k]);
    }
    assert(same_front(a, c, at));
    if i < j { assert(b[i] == c[i]); }
    if j < i { assert(a[j] == b[j]); }
    assert(a[at] < c[at]);
}

/// A deadline that a write told is told by no later write of the batch.
proof fn no_deadline_is_told_twice(told: Told, step: Step, later: Step)
    requires tells(told, step),
    ensures !tells(then(told, step), later),
{
}

/// The close shows the step that is still open, and no later poll takes it away.
proof fn a_close_shows_the_open_step_for_good(position: i64, now: i64, later: i64, closing: bool)
    ensures
        in_time(position, now, true),
        position_after(position, now, true) == i64::MAX,
        stands(i64::MAX, later, closing),
{
}

}
