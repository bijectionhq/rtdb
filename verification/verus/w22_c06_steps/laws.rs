//! Composition laws for submission envelopes, secret references, trajectories, credential fences and boundary roots.

use crate::{
    boundary_step as boundary, cell_step as cell, envelope_step as envelope, float, secret_step as secret,
    trajectory_step as trajectory,
};
use vstd::prelude::*;

verus! {

/// A request that is planned and not refused may be sent fresh under the epoch premise that it was planned with.
proof fn a_planned_request_is_admitted_as_planned(guards: usize, limit: u32, mixed: bool, repartition: bool, expects: bool)
    ensures
        envelope::admitted(Some(envelope::first_plan(guards, limit, mixed, repartition, expects)), expects) matches Some(admission)
            ==> envelope::takes_fresh(admission, expects),
{
}

/// No plan stages a request that rests on an epoch premise.
proof fn an_epoch_premise_is_never_staged(guards: usize, limit: u32, mixed: bool, repartition: bool)
    ensures !(envelope::first_plan(guards, limit, mixed, repartition, true) is Staged), envelope::beyond_inline(true) is Exceeded,
{
}

/// A retained request is given back, and authorizes no fresh one.
proof fn a_replay_authorizes_nothing_fresh(expects: bool, asked: bool)
    ensures envelope::admitted(None, expects) matches Some(admission) && !envelope::takes_fresh(admission, asked),
{
}

/// What the guards are charged does not depend on their order.
proof fn a_charge_ignores_the_order_of_guards(held: envelope::Recipes, one: envelope::GuardCharge, other: envelope::GuardCharge)
    ensures
        envelope::with_guard(envelope::with_guard(held, one), other) == envelope::with_guard(envelope::with_guard(held, other), one),
{
}

/// No later edit takes an erase out of the part that all erases share.
proof fn erases_are_never_uncharged(held: envelope::Terminal, erase: bool, bytes: usize)
    ensures
        held.count <= envelope::with_edit(held, erase, bytes).count,
        held.bytes <= envelope::with_edit(held, erase, bytes).bytes,
{
}

/// No text is a reference both as a key and as a tag.
proof fn a_key_is_no_tag(text: Seq<u8>)
    ensures secret::keyed(text) is Some ==> secret::tagged(text) is None,
{
}

/// A secret that ends in no line ending is taken whole.
proof fn a_secret_without_an_ending_is_whole(raw: Seq<u8>)
    requires raw.len() > 0, raw[raw.len() - 1] != 10,
    ensures secret::without_ending(raw) == raw.len(),
{
}

/// Both ends of a step lie on it.
proof fn the_ends_of_a_step_lie_on_it()
    ensures trajectory::on_step(0.0f64), trajectory::on_step(1.0f64),
{
    assert(0.0f64.ieee_le(0.0f64) && 0.0f64.ieee_le(1.0f64) && 1.0f64.ieee_le(1.0f64)) by (bit_vector);
}

/// Only a number is a fraction of a step.
proof fn a_fraction_is_a_number(fraction: f64)
    requires trajectory::on_step(fraction),
    ensures float::number(fraction),
{
    float::ordered_are_numbers(0.0f64, fraction);
}

/// The suffix starting at the first excess score, including every tie, consumes no slots.
proof fn cutoff_bounds_the_prefix(scores: Seq<f64>, rank: nat, n: nat)
    requires
        rank < scores.len(), n <= scores.len(),
        forall|i: int| rank <= i < scores.len() ==> (#[trigger] scores[i]).ieee_le(scores[rank as int]),
    ensures
        trajectory::kept_prefix(scores, scores[rank as int], n).len() <= n,
        trajectory::kept_prefix(scores, scores[rank as int], n).len() <= rank,
    decreases n,
{
    if n > 0 {
        cutoff_bounds_the_prefix(scores, rank, (n - 1) as nat);
        if rank < n {
            assert(!float::above(scores[n - 1], scores[rank as int]));
        }
    }
}

/// Counting and emitting indices agree on the same scores at the selected tolerance.
fn first_excess_score_fits(scores: &[f64], rank: usize)
    requires
        float::ieee(), rank < scores@.len() <= u32::MAX,
        forall|i: int| rank <= i < scores@.len() ==> (#[trigger] scores@[i]).ieee_le(scores@[rank as int]),
{
    let tolerance = scores[rank];
    let count = trajectory::significant_count(scores, tolerance);
    let kept = trajectory::retained_indices(scores, tolerance);
    proof {
        cutoff_bounds_the_prefix(scores@, rank as nat, scores@.len());
        assert(count == kept@.len() && count <= rank);
    }
}

/// The fence of a credential is no later than the end of its certificate, and less than a microsecond before it.
proof fn a_fence_never_outlives_its_certificate(seconds: u64, nanos: u32)
    ensures
        cell::micros(seconds, nanos) * 1_000 <= seconds * 1_000_000_000 + nanos,
        seconds * 1_000_000_000 + nanos < cell::micros(seconds, nanos) * 1_000 + 1_000,
{
}

/// A checkpoint that is the boundary of one sealed end is that of no other.
proof fn a_checkpoint_is_the_boundary_of_one_end(through: u64, one: u64, other: u64, masked: u64, floor: u64)
    requires boundary::is_boundary(true, through, one, masked, floor), boundary::is_boundary(true, through, other, masked, floor),
    ensures one == other,
{
}

/// The last erase that a boundary root is certified with is one that its published checkpoint is taken with.
proof fn a_derived_boundary_is_found_again(end: u64, scanned: u64, floor: u64)
    ensures boundary::is_boundary(true, end, end, boundary::high(scanned, floor), floor),
{
}

/// A sealed end has one successor position, so two segments that continue it start at one place.
proof fn a_sealed_end_is_continued_at_one_place(end: u64, one: u64, other: u64)
    requires boundary::continues(end, one), boundary::continues(end, other),
    ensures one == other,
{
}

}
