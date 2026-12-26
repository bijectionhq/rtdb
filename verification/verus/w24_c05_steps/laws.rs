//! Composition laws for the decisions used by the four production callers.

use crate::{capture_step, jobs_step, transaction_step};
use vstd::prelude::*;

verus! {

/// Whether a clock is present makes no difference to the turn reservation.
fn capacity_depends_only_on_freshness(fresh: bool, time: i64) {
    let timed = transaction_step::prepare(fresh, Some(time));
    let untimed = transaction_step::prepare(fresh, None::<i64>);
    assert((timed is RequireTurn) == (untimed is RequireTurn));
    if !fresh {
        assert(timed is Witness && untimed is Ready);
        if let transaction_step::Preparation::Witness(witness) = timed {
            assert(witness == time);
        }
    }
}

fn release_counts_at_a_stationary_floor(resolved: usize, held: bool) {
    let settled = transaction_step::settled_any(resolved);
    let changed = transaction_step::advanced(settled, false, held);
    assert(changed == (resolved > 0 || !held));
}

/// Whatever a later collection does, it takes back no progress that was made before it.
proof fn no_collection_takes_progress_back(moved: bool, keys_retained: bool)
    ensures transaction_step::progressed(true, moved, keys_retained),
{
}

/// A family has made the same progress in whichever order its histories are collected.
proof fn progress_ignores_the_order_of_collections(before: bool, one: (bool, bool), other: (bool, bool))
    ensures
        transaction_step::progressed(transaction_step::progressed(before, one.0, one.1), other.0, other.1)
            == transaction_step::progressed(transaction_step::progressed(before, other.0, other.1), one.0, one.1),
{
}

/// Each reading of the clock is folded once: outside the decision on a replay, and never there on a fresh attempt.
proof fn only_a_replay_carries_its_time_outside_the_decision<T>(fresh: bool, lower: T)
    ensures (transaction_step::carried(fresh, Some(lower)) is Some) == !fresh,
{
}

/// A writer that was admitted has an entry that was read, whatever the error of a failed read is.
proof fn a_failed_read_admits_no_writer<E>(read: Result<bool, E>)
    requires jobs_step::admits(read),
    ensures read is Ok, read->Ok_0,
{
}

/// What stands among the other databases under the default's own name is never read.
proof fn no_other_entry_shadows_the_default<T>(default: T, one: Option<T>, other: Option<T>)
    ensures
        capture_step::meant(true, default, one) == capture_step::meant(true, default, other),
        capture_step::meant(true, default, one) is Some,
{
}

}
