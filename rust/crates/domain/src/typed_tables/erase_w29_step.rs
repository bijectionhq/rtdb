//! Which column of a stored put shows the units that a closure matches.
//!
//! `verification/verus/w29_c19_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The column of a posting under a hold, or that of every other row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if posting { held } else { plain }))]
pub(super) fn matched_column<T>(posting: bool, held: T, plain: T) -> T {
    if posting { held } else { plain }
}
