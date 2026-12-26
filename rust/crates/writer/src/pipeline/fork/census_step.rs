//! From which generation the birth census of a filtered fork counts the rows of a table.
//!
//! `verification/verus/w28_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A definition says whether its table is dropped, and at which generation the table began.
pub(crate) open spec fn counted_from(defined: Option<(bool, u64)>) -> Option<u64> {
    match defined {
        Some((dropped, generation)) => if dropped { None } else { Some(generation) },
        None => Some(0),
    }
}

}

/// The generation to count from, or `None` where the table is dropped and counts nothing. A table without a definition is in
/// its first generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted_from(defined)))]
pub(crate) fn counted_generation(defined: Option<(bool, u64)>) -> Option<u64> {
    match defined {
        None => Some(0),
        Some((true, _)) => None,
        Some((false, generation)) => Some(generation),
    }
}
