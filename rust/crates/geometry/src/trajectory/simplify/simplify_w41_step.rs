//! What becomes of a span once its farthest point is known.
//!
//! `verification/verus/w41_c03_steps` mounts this file, and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Turn {
    /// Every point from `from` up to but not at `to` has the significance of the farthest one.
    Level { from: usize, to: usize },
    /// The point at `at` stays, and each side of it is a span of its own.
    Split { at: usize },
}

/// The turn of the span from `first` to `last`, whose farthest point is `winner`. `within` says that the point lies within the
/// tolerance. The two ends of a span are never levelled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first < winner < last,
    ensures
        within ==> out == (Turn::Level { from: (first + 1) as usize, to: last }),
        !within ==> out == (Turn::Split { at: winner }),
))]
pub(super) fn turn(within: bool, first: usize, winner: usize, last: usize) -> Turn {
    if within { Turn::Level { from: first + 1, to: last } } else { Turn::Split { at: winner } }
}
