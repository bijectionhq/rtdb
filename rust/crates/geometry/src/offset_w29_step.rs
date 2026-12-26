//! What bound a buffer needs, how it divides that bound, and how a trial moves its radius until its side holds.
//!
//! `verification/verus/w29_c20_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, greatest, is_above, least, lowered, over, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, less, more, number, product, quotient};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `value` is above half of `whole`.
pub open spec fn above_half(value: f64, whole: f64, out: bool) -> bool {
    exists|half: f64| #[trigger] quotient(whole, 2.0f64, half) && out == above(value, half)
}

/// Half a margin outside the distance is out of the reach of `nearest`, so that an outer boundary runs too near.
pub open spec fn too_near(nearest: f64, metres: f64, margin: f64, out: bool) -> bool {
    exists|half: f64, bar: f64| #[trigger] quotient(margin, 2.0f64, half) && #[trigger] more(metres, half, bar)
        && out == above(bar, nearest)
}

/// Half a margin inside the distance is passed by `farthest`, so that an inner boundary runs too far out.
pub open spec fn too_far(farthest: f64, metres: f64, margin: f64, out: bool) -> bool {
    exists|half: f64, bar: f64| #[trigger] quotient(margin, 2.0f64, half) && #[trigger] less(metres, half, bar)
        && out == above(farthest, bar)
}

/// `next` is the radius with what the nearest position lacks to the distance and its margin.
pub open spec fn widened(radius: f64, nearest: f64, metres: f64, margin: f64, next: f64) -> bool {
    exists|goal: f64, gap: f64| #[trigger] more(metres, margin, goal) && #[trigger] less(goal, nearest, gap)
        && more(radius, gap, next)
}

/// `next` is the radius less what the farthest position has beyond the distance, and the margin.
pub open spec fn narrowed(radius: f64, farthest: f64, metres: f64, margin: f64, next: f64) -> bool {
    exists|gap: f64, whole: f64| #[trigger] less(farthest, metres, gap) && #[trigger] more(gap, margin, whole)
        && less(radius, whole, next)
}

}

/// Whether a bound allows no deviation at all, which no curve meets with chords.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> budget.ieee_le(0.0f64),
))]
pub(crate) fn allows_none(budget: f64) -> bool {
    at_most(budget, 0.0)
}

/// The sag that chords may have: half the bound, and never more than the distance itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), number(metres),
    ensures
        out.ieee_le(metres),
        exists|half: f64| #[trigger] quotient(budget, 2.0f64, half) && (out == half || out == metres)
            && (number(half) ==> out.ieee_le(half)),
))]
pub(crate) fn chord_sag(budget: f64, metres: f64) -> f64 {
    let half = over(budget, 2.0);
    #[cfg(verus_keep_ghost)]
    proof! { assert(quotient(budget, 2.0f64, half)); }
    least(half, metres)
}

/// Whether the sag takes in the whole distance, so that the fewest vertices do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> metres.ieee_le(sag),
))]
pub(crate) fn spans_distance(sag: f64, metres: f64) -> bool {
    at_most(metres, sag)
}

/// Whether a full turn can have the vertices that it needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> (finite && needed.ieee_le(limit)),
))]
pub(crate) fn turn_fits(finite: bool, needed: f64, limit: f64) -> bool {
    finite && at_most(needed, limit)
}

/// The margin by which a side holds: a micrometre, or less where the distance or the bound is small.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out.ieee_le(1e-6f64),
        exists|part: f64| #[trigger] product(metres, 1e-3f64, part) && (number(part) ==> out.ieee_le(part)),
        exists|part: f64| #[trigger] quotient(budget, 4.0f64, part) && (number(part) ==> out.ieee_le(part)),
))]
pub(crate) fn side_margin(metres: f64, budget: f64) -> f64 {
    let (of_distance, of_bound) = (times(metres, 1e-3), over(budget, 4.0));
    let smaller = least(1e-6, of_distance);
    let out = least(smaller, of_bound);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1e-6f64.ieee_le(1e-6f64)) by (bit_vector);
        crate::float::ordered_are_numbers(smaller, 1e-6f64);
        crate::float::in_order(out, smaller, 1e-6f64);
        if number(of_distance) { crate::float::in_order(out, smaller, of_distance); }
        assert(product(metres, 1e-3f64, of_distance));
        assert(quotient(budget, 4.0f64, of_bound));
    }
    out
}

/// How far a boundary strays to either side of the distance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|beyond: f64, short: f64| #[trigger] less(farthest, metres, beyond) && #[trigger] less(metres, nearest, short)
        && (out == beyond || out == short) && (number(beyond) ==> beyond.ieee_le(out)) && (number(short) ==> short.ieee_le(out)),
))]
pub(crate) fn strays(nearest: f64, farthest: f64, metres: f64) -> f64 {
    let (beyond, short) = (lowered(farthest, metres), lowered(metres, nearest));
    #[cfg(verus_keep_ghost)]
    proof! { assert(less(farthest, metres, beyond) && less(metres, nearest, short)); }
    greatest(beyond, short)
}

/// Whether a deviation is beyond its bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> above(deviation, budget),
))]
pub(crate) fn exceeds(deviation: f64, budget: f64) -> bool {
    is_above(deviation, budget)
}

/// Whether a value takes more than half of a whole: rounding of its margin, or an edge of its bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures above_half(value, whole, out),
))]
pub(crate) fn passes_half(value: f64, whole: f64) -> bool {
    let half = over(whole, 2.0);
    #[cfg(verus_keep_ghost)]
    proof! { assert(quotient(whole, 2.0f64, half)); }
    is_above(value, half)
}

/// The next radius of an outer buffer, or nothing where its nearest position keeps half the margin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        too_near(nearest, metres, margin, out is Some),
        out matches Some(next) ==> widened(radius, nearest, metres, margin, next),
))]
pub(crate) fn pushed_out(radius: f64, nearest: f64, metres: f64, margin: f64) -> Option<f64> {
    let half = over(margin, 2.0);
    let bar = raised(metres, half);
    #[cfg(verus_keep_ghost)]
    proof! { assert(quotient(margin, 2.0f64, half) && more(metres, half, bar)); }
    if is_above(bar, nearest) {
        let goal = raised(metres, margin);
        let gap = lowered(goal, nearest);
        #[cfg(verus_keep_ghost)]
        proof! { assert(more(metres, margin, goal) && less(goal, nearest, gap)); }
        Some(raised(radius, gap))
    } else {
        None
    }
}

/// The next radius of an inner buffer, or nothing where its farthest position keeps half the margin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        too_far(farthest, metres, margin, out is Some),
        out matches Some(next) ==> narrowed(radius, farthest, metres, margin, next),
))]
pub(crate) fn pulled_in(radius: f64, farthest: f64, metres: f64, margin: f64) -> Option<f64> {
    let half = over(margin, 2.0);
    let bar = lowered(metres, half);
    #[cfg(verus_keep_ghost)]
    proof! { assert(quotient(margin, 2.0f64, half) && less(metres, half, bar)); }
    if is_above(farthest, bar) {
        let gap = lowered(farthest, metres);
        let whole = raised(gap, margin);
        #[cfg(verus_keep_ghost)]
        proof! { assert(less(farthest, metres, gap) && more(gap, margin, whole)); }
        Some(lowered(radius, whole))
    } else {
        None
    }
}

/// Whether a radius is used up, so that no stadium has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> radius.ieee_le(0.0f64),
))]
pub(crate) fn is_used_up(radius: f64) -> bool {
    at_most(radius, 0.0)
}

/// Whether the least distance along a chord is looked for before the farther probe, not after the nearer one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> nearer.ieee_le(farther),
))]
pub(crate) fn lies_before(nearer: f64, farther: f64) -> bool {
    at_most(nearer, farther)
}

/// The bytes of a round stadium, two ordinates to a vertex.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if vertices * 16 > usize::MAX { usize::MAX as int } else { vertices * 16 },
))]
pub(crate) fn ring_bytes(vertices: usize) -> usize {
    vertices.saturating_mul(16)
}
