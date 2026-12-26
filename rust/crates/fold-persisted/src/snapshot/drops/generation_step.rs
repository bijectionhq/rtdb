//! Which generation of a table a read shows.
//!
//! `verification/verus/w28_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The generation of the definition at the instant of a read, given whether it is a drop. A table without a definition
/// line was never dropped, so it is of generation zero.
pub open spec fn shown(line: Option<(bool, u64)>) -> Option<u64> {
    match line {
        None => Some(0),
        Some((dropped, generation)) => if dropped { None } else { Some(generation) },
    }
}

}

/// The version of the drop that the shown table follows. `None` while the table is dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shown(line)))]
pub(super) fn shown_generation(line: Option<(bool, u64)>) -> Option<u64> {
    match line {
        None => Some(0),
        Some((true, _)) => None,
        Some((false, generation)) => Some(generation),
    }
}
