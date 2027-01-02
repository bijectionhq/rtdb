//! Fleet replay sampling and the partition and trial bounds of a ddmin reduction.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/guidance` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The high 53 bits of the mixed seed are exactly representable in binary64.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (seed.wrapping_mul(0x9e37_79b9_7f4a_7c15u64) >> 11u64),
        out < 0x20_0000_0000_0000u64,
))]
pub fn replay_fraction(seed: u64) -> u64 {
    let mixed = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15u64);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(mixed == seed.wrapping_mul(0x9e37_79b9_7f4a_7c15u64));
        assert(mixed >> 11u64 < 0x20_0000_0000_0000u64) by (bit_vector);
    }
    mixed >> 11u64
}

/// Select the seed exactly when its sample lies below the exclusive cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ((seed.wrapping_mul(0x9e37_79b9_7f4a_7c15u64) >> 11u64) < cutoff),
        (cutoff == 0) ==> !out,
        (cutoff >= 0x20_0000_0000_0000u64) ==> out,
))]
pub fn replay_selected(seed: u64, cutoff: u64) -> bool {
    replay_fraction(seed) < cutoff
}

/// Computes partition boundary `i` when splitting `len` steps into `parts` balanced chunks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        parts > 0,
        parts <= len,
        i <= parts,
    ensures
        out <= len,
        (i == 0) ==> (out == 0),
        (i == parts) ==> (out == len),
))]
pub fn ddmin_boundary(len: usize, parts: usize, i: usize) -> usize {
    let width = len / parts;
    let extra = len % parts;
    let rem = if i < extra { i } else { extra };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts * width + extra == len) by (nonlinear_arith)
            requires parts > 0, width == len / parts, extra == len % parts;
        assert(i * width <= parts * width) by (nonlinear_arith)
            requires i <= parts, width >= 0;
        assert(extra < parts) by (nonlinear_arith)
            requires parts > 0, extra == len % parts;
        assert(rem <= extra);
        if i == 0 {
            assert(i * width == 0) by (nonlinear_arith) requires i == 0;
        }
        if i == parts {
            assert(rem == extra);
        }
    }
    i * width + rem
}

/// Doubles the ddmin granularity `parts`, clamped to `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    requires
        parts > 0,
        parts <= len,
    ensures
        parts <= next && next <= len,
        (parts <= len / 2) ==> (next == parts * 2),
        (parts > len / 2) ==> (next == len),
))]
pub fn ddmin_next_parts(parts: usize, len: usize) -> usize {
    if parts <= len / 2 { parts * 2 } else { len }
}

/// Splits a ddmin bucket of `width >= 2` into two positive halves `(left, right)` with `left >= right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        width >= 2,
    ensures
        out.0 + out.1 == width,
        out.0 >= out.1,
        out.1 >= 1,
        out.0 < width,
))]
pub fn ddmin_bisect(width: usize) -> (usize, usize) {
    let left = width / 2 + width % 2;
    let right = width - left;
    (left, right)
}

/// Whether a hierarchical ddmin run has exhausted a positive `max_trials` budget.
#[cfg_attr(verus_keep_ghost, verus_spec(exhausted =>
    ensures
        exhausted == (max_trials != 0 && trials >= max_trials),
))]
pub fn ddmin_trials_exhausted(max_trials: usize, trials: usize) -> bool {
    max_trials != 0 && trials >= max_trials
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parts < len),
))]
pub(super) fn can_refine(parts: usize, len: usize) -> bool {
    parts < len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if count > 1 { current } else { None }),
))]
pub fn sweep_width(count: usize, current: Option<usize>) -> Option<usize> {
    if count > 1 { current } else { None }
}
