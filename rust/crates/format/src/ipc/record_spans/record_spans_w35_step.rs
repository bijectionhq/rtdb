//! Which offsets a planned column writes, and how wide its fixed values are.
//!
//! `verification/verus/w35_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The offsets of a column: those that its only source lends, or else the ones built for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    lent matches Some(held) ==> out == held,
    lent is None ==> out == built,
))]
pub(super) fn column_offsets<T>(lent: Option<T>, built: T) -> T {
    match lent {
        Some(held) => held,
        None => built,
    }
}

/// The bytes of one value: what a fixed binary type states, or else the width of a primitive type.
/// A type with neither has no width, so its values cannot be cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stated is Some ==> out == stated,
    stated is None ==> out == primitive,
))]
pub(super) fn value_width(stated: Option<usize>, primitive: Option<usize>) -> Option<usize> {
    match stated {
        Some(width) => Some(width),
        None => primitive,
    }
}
