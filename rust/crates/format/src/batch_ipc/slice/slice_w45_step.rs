//! When a slice of a dense union keeps the offsets that it was given.
//!
//! `verification/verus/w45_c04_steps` mounts this file and `rust/crates/format` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn at_zero(starts: Seq<usize>) -> bool {
    forall|leg: int| 0 <= leg < starts.len() ==> #[trigger] starts[leg] == 0
}

}

/// Whether every leg begins at its first row, so that no offset into a leg moves.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at_zero(starts@)))]
pub(super) fn starts_at_zero(starts: &[usize]) -> bool {
    let mut leg = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            leg <= starts.len(),
            forall|i: int| 0 <= i < leg ==> #[trigger] starts@[i] == 0,
        decreases starts.len() - leg,
    ))]
    while leg < starts.len() {
        if starts[leg] != 0 { return false; }
        leg += 1;
    }
    true
}
