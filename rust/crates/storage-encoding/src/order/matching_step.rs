//! The places from which the members of a set are taken, when each may be taken once.
//!
//! `verification/verus/w28_c16_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The place that stands at `at` among `many` places, of which the first one is last.
pub open spec fn place_at(many: int, at: int) -> int { many - 1 - at }

}

/// Every place below `many` once, the first one last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == many,
        forall|i: int| 0 <= i < many ==> #[trigger] out@[i] == place_at(many as int, i),
))]
pub(super) fn places(many: usize) -> Vec<usize> {
    let mut rest: Vec<usize> = Vec::with_capacity(many);
    let mut place = many;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            place <= many, rest@.len() == many - place,
            forall|i: int| 0 <= i < rest@.len() ==> #[trigger] rest@[i] == place_at(many as int, i),
        decreases place,
    ))]
    while place > 0 {
        place -= 1;
        rest.push(place);
    }
    rest
}
