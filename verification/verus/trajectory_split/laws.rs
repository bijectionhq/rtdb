//! Candidate offsets, split bounds and score retention use the same source run.

use crate::{float, simplify_step as span, trajectory_step as selection};
use vstd::prelude::*;

verus! {

proof fn each_candidate_is_strictly_inside_the_span(first: int, last: int, offset: int)
    requires 0 <= offset < span::interior(first, last),
    ensures span::splittable(first, last), first < span::original(first, offset) < last,
{
}

proof fn splitting_removes_exactly_the_winner(first: int, last: int, offset: int)
    requires 0 <= offset < span::interior(first, last),
    ensures span::interior(first, span::original(first, offset))
        + span::interior(span::original(first, offset), last) + 1 == span::interior(first, last),
{
}

/// Every enumerated offset names a split in the original run.
/// The two children partition the remaining candidates and inherit the parent's cap.
fn split_at_a_candidate<T: Copy>(first: usize, last: usize, offset: usize, cap: T)
    requires offset < span::interior(first as int, last as int),
{
    let active = span::has_interior(first, last);
    assert(active);
    let count = span::interior_count(first, last);
    let start = span::interior_start(first);
    let winner = span::source_index(first, offset);
    assert(start + count == last);
    assert(winner == start + offset);
    let (left, right) = span::children(first, winner, last, cap);
    assert(left.0 == first && left.1 == right.0 && right.1 == last);
    assert(left.2 == cap && right.2 == cap);
    assert(span::interior(left.0 as int, left.1 as int) == offset);
    assert(span::interior(right.0 as int, right.1 as int) + 1 + offset == count);
}

/// A point with a score above the cutoff appears exactly once, at the number of earlier survivors.
proof fn source_slot(scores: Seq<f64>, tolerance: f64, n: nat, source: nat, slot: int)
    requires n <= scores.len() <= u32::MAX, source < scores.len(),
    ensures ({
        let kept = selection::kept_prefix(scores, tolerance, n);
        (0 <= slot < kept.len() && kept[slot] == source as u32) <==>
            (source < n && float::above(scores[source as int], tolerance)
                && slot == selection::kept_prefix(scores, tolerance, source).len())
    }),
    decreases n,
{
    reveal(selection::kept_prefix);
    if n > 0 {
        let previous = (n - 1) as nat;
        source_slot(scores, tolerance, previous, source, slot);
        let prior = selection::kept_prefix(scores, tolerance, previous);
        let kept = selection::kept_prefix(scores, tolerance, n);
        if float::above(scores[n - 1], tolerance) {
            assert(kept == prior.push(previous as u32));
            if 0 <= slot < prior.len() { assert(kept[slot] == prior[slot]); }
            if slot == prior.len() { assert(kept[slot] == previous as u32); }
        } else {
            assert(kept == prior);
        }
    }
}

/// The caller selects all runs at the same tolerance, but each rank starts from zero.
fn each_run_uses_its_own_ranks(runs: &[Vec<f64>], tolerance: f64, run: usize, source: usize, slot: usize)
    requires
        float::ieee(),
        forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i])@.len() <= u32::MAX,
        run < runs@.len(), source < runs@[run as int]@.len(),
{
    let kept = selection::retained_runs(runs, tolerance);
    proof {
        let scores = runs@[run as int]@;
        let selected = kept@[run as int]@;
        source_slot(scores, tolerance, scores.len(), source as nat, slot as int);
        assert((slot < selected.len() && selected[slot as int] == source as u32) <==>
            (float::above(scores[source as int], tolerance)
                && slot == selection::kept_prefix(scores, tolerance, source as nat).len()));
    }
}

}
