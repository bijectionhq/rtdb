//! Trajectory interpolation and selection of significant positions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above, lowered, raised};

#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, less, more};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `delta` with one turn taken from it east of 180, or added to it west of `west`.
pub(crate) open spec fn shorter(west: f64, delta: f64, out: f64) -> bool {
    if above(delta, 180.0f64) { less(delta, 360.0f64, out) }
    else if above(west, delta) { more(delta, 360.0f64, out) }
    else { out == delta }
}

pub(crate) open spec fn half_turn_west(west: f64) -> bool { less(0.0f64, 180.0f64, west) }

pub(crate) open spec fn on_step(fraction: f64) -> bool { 0.0f64.ieee_le(fraction) && fraction.ieee_le(1.0f64) }

/// Original indices in source order. A tie with the cutoff takes no slot.
#[verifier::opaque]
pub(crate) open spec fn kept_prefix(values: Seq<f64>, tolerance: f64, n: nat) -> Seq<u32>
    recommends n <= values.len(),
    decreases n,
{
    if n == 0 { Seq::empty() }
    else {
        let prior = kept_prefix(values, tolerance, (n - 1) as nat);
        if above(values[n - 1], tolerance) { prior.push((n - 1) as u32) } else { prior }
    }
}

}

/// The displacement `delta` between two longitudes, along the shorter arc.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|west: f64| #[trigger] half_turn_west(west) && shorter(west, delta, out),
))]
pub(crate) fn shorter_arc(delta: f64) -> f64 {
    let west = lowered(0.0, 180.0);
    #[cfg(verus_keep_ghost)]
    proof! { assert(half_turn_west(west)); }
    if is_above(delta, 180.0) {
        lowered(delta, 360.0)
    } else if is_above(west, delta) {
        raised(delta, 360.0)
    } else {
        delta
    }
}

/// Whether the fraction lies in [0, 1]. NaN does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == on_step(fraction)))]
pub(crate) fn is_on_step(fraction: f64) -> bool {
    at_most(0.0, fraction) && at_most(fraction, 1.0)
}

/// Count the scores that would survive the requested tolerance before choosing a cutoff.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the score index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out == kept_prefix(scores@, tolerance, scores@.len()).len(),
        out <= scores@.len(),
))]
pub(crate) fn significant_count(scores: &[f64], tolerance: f64) -> usize {
    let mut at = 0usize;
    let mut count = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(kept_prefix(scores@, tolerance, 0).len() == 0) by { reveal(kept_prefix); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            count <= at <= scores@.len(),
            count == kept_prefix(scores@, tolerance, at as nat).len(),
        decreases scores@.len() - at,
    ))]
    while at < scores.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(kept_prefix); }
        if is_above(scores[at], tolerance) {
            count += 1;
        }
        at += 1;
    }
    count
}

/// The request bound of 10,000 points covers every source index, including both endpoints.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the source index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), run@.len() <= u32::MAX,
    ensures
        out@ == kept_prefix(run@, tolerance, run@.len()),
        out@.len() <= run@.len(),
))]
pub(crate) fn retained_indices(run: &[f64], tolerance: f64) -> Vec<u32> {
    let mut kept = Vec::new();
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(kept_prefix(run@, tolerance, 0) == Seq::empty()) by { reveal(kept_prefix); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            kept@.len() <= at <= run@.len() <= u32::MAX,
            kept@ == kept_prefix(run@, tolerance, at as nat),
        decreases run@.len() - at,
    ))]
    while at < run.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(kept_prefix); }
        if is_above(run[at], tolerance) {
            kept.push(at as u32);
        }
        at += 1;
    }
    kept
}

/// Every run keeps its own index space, including an empty run between nonempty ones.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the run index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        ieee(),
        forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i])@.len() <= u32::MAX,
    ensures
        out@.len() == runs@.len(),
        forall|i: int| 0 <= i < out@.len() ==>
            (#[trigger] out@[i])@ == kept_prefix(runs@[i]@, tolerance, runs@[i]@.len()),
))]
pub(crate) fn retained_runs(runs: &[Vec<f64>], tolerance: f64) -> Vec<Vec<u32>> {
    let mut kept: Vec<Vec<u32>> = Vec::with_capacity(runs.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            kept@.len() == at, at <= runs@.len(),
            forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i])@.len() <= u32::MAX,
            forall|i: int| 0 <= i < at ==>
                (#[trigger] kept@[i])@ == kept_prefix(runs@[i]@, tolerance, runs@[i]@.len()),
        decreases runs@.len() - at,
    ))]
    while at < runs.len() {
        let selected = retained_indices(&runs[at], tolerance);
        kept.push(selected);
        #[cfg(verus_keep_ghost)]
        proof! {
            let run = runs@[at as int]@;
            assert(kept@[at as int]@ == kept_prefix(run, tolerance, run.len()));
        }
        at += 1;
    }
    kept
}
