//! Which of two changes to a table a guard meets first.
//!
//! `verification/verus/w41_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The earlier of two positions. A change that did not happen has none.
pub(crate) open spec fn first(held: Option<u64>, other: Option<u64>) -> Option<u64> {
    match (held, other) {
        (Some(one), Some(two)) => if one <= two { Some(one) } else { Some(two) },
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}

}

/// The position of the first of two changes, or none where neither happened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first(held, other)))]
pub(crate) fn first_of(held: Option<u64>, other: Option<u64>) -> Option<u64> {
    let Some(left) = held else { return other; };
    let Some(right) = other else { return held; };
    if right < left { other } else { held }
}
