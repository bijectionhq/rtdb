//! Step meters, expiry entries, principal revocations and batch removals.

use crate::counter_step::{in_time, position_after, stands};
use crate::principal_revocations_step::{addition, before, preserves, same_front};
use crate::removals::{all_due, expired_at};
use vstd::prelude::*;

verus! {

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

/// Every entry of an admitted sweep folds at its own deadline, including at the commit instant.
fn an_admitted_sweep_folds_each_deadline(deadlines: &[i64], index: usize, now: i64)
    requires index < deadlines@.len(),
{
    let admitted = all_due(deadlines, now);
    let end = deadlines[index];
    let folded = expired_at(Some(end), now);
    assert(admitted ==> folded == Some(end));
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
