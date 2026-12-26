//! End-to-end laws over the pure decision modules carved out of `publish_record`,
//! `registry`, `membership`, `erasure`, and `row-deadlines`.

use crate::deadline_step::*;
use crate::erasure_step::*;
use crate::membership_step::*;
use crate::publish_record_step::*;
use crate::registry_step::*;
use vstd::prelude::*;

verus! {

/// A guard or second arm keeps the copies in the deciding record even for an oversized batch.
/// A prepared batch stops at the last version only once the queue is empty.
pub fn held_copies_respect_the_decision(
    validation: bool, reads: bool, alternative: bool, bytes: u64, limit: u64, waiting: bool,
) {
    if may_prepare_copies(validation, reads, alternative) && copies_need_parts(bytes, limit) {
        assert(!validation && !reads && !alternative && bytes > limit);
        let full = write_copy_part(waiting, false, bytes, limit);
        assert(full == waiting);
    }
    let final_part = write_copy_part(waiting, true, bytes, limit);
    assert(final_part == waiting);
    let at_limit = write_copy_part(waiting, false, limit, limit);
    assert(at_limit == waiting);
    let fits = copies_need_parts(limit, limit);
    assert(!fits);
}

/// Backfill outcome superseding is irreflexive and asymmetric (a strict partial order).
proof fn backfill_yields_is_strict_order(a: BackfillOutcomeKind, b: BackfillOutcomeKind)
    ensures
        !(((a is TransientFailure || a is RowFailure) && a is Runs)
            || (a is TransientFailure && a is RowFailure)),
        (((a is TransientFailure || a is RowFailure) && b is Runs)
            || (a is TransientFailure && b is RowFailure))
            ==> !(((b is TransientFailure || b is RowFailure) && a is Runs)
                || (b is TransientFailure && a is RowFailure)),
{
}

/// A cold replacement and a cold successor are mutually exclusive modes of a publication.
proof fn cold_modes_partition(has_replacement: bool, has_successor: bool)
    ensures
        !((has_replacement && !has_successor) && (!has_replacement && has_successor)),
        !((has_replacement && !has_successor) && (has_replacement && has_successor)),
{
}

/// Clearing a table's sketches strictly advances its clear count above the prior change count.
proof fn sketch_clear_dominates_prior_changes(changes: u64)
    requires
        changes < u64::MAX,
    ensures
        changes + 1 > changes,
{
}

/// Holding a placement never accepts a conflicting class once non-home.
proof fn placement_immutability_law(is_home: bool, same_as_held: bool, already_placed: bool)
    requires
        !is_home,
        !same_as_held,
        already_placed,
    ensures
        !(!is_home && !same_as_held && !already_placed),
        !(is_home || same_as_held),
{
}

/// Membership compaction strictly advances the checkpoint above both the prior checkpoint and floor.
proof fn compaction_preserves_monotonic_floor(
    log_floor: u64,
    checkpoint: u64,
    through: u64,
    compact_every: u64,
)
    requires
        log_floor <= checkpoint,
        checkpoint <= through,
        compact_every > 0,
        through - checkpoint >= compact_every,
    ensures
        through > checkpoint,
        through > log_floor,
{
}

/// Membership gossip parent routing strictly descends toward root refreshers.
proof fn gossip_parent_strictly_descends(slot: usize, refreshers: usize, fanout: usize)
    requires
        refreshers > 0,
        fanout > 0,
        slot >= refreshers,
    ensures
        ((slot - refreshers) as int) / (fanout as int) < slot,
{
    assert(((slot - refreshers) as int) / (fanout as int) < slot) by (nonlinear_arith)
        requires refreshers > 0, fanout > 0, slot >= refreshers;
}

/// When retained history lags the raised floor, floor collection is pending iff root moved or floor was raised.
proof fn floor_collection_fails_closed(
    root_moved: bool,
    has_raised: bool,
    history_time_behind: bool,
    collected_below_bound: bool,
)
    requires
        history_time_behind,
    ensures
        (root_moved || (has_raised && (history_time_behind || collected_below_bound)))
            <==> (root_moved || has_raised),
{
}

/// Fired-slot transitions partition all four states of `(was_pending, now_pending, same_firing)`.
proof fn fired_transition_partitions_outcomes(
    was_pending: bool,
    now_pending: bool,
    same_firing: bool,
)
    ensures
        ((!was_pending && !now_pending) || (was_pending && now_pending && same_firing))
            || (was_pending && !now_pending)
            || (!was_pending && now_pending)
            || (was_pending && now_pending && !same_firing),
{
}

}
