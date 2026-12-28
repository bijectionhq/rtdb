//! The ceiling that a refused page names, and the left fact at which the page of a join begins.
//!
//! `verification/verus/w32_c05_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most bytes that a page may take, as its refusal tells it. A page without a ceiling could take any number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    most matches Some(bytes) ==> out == bytes,
    most is None ==> out == u64::MAX,
))]
pub(super) fn told_ceiling(most: Option<u64>) -> u64 {
    match most {
        Some(bytes) => bytes,
        None => u64::MAX,
    }
}

/// The left fact at which the page of a join begins: the one that its cursor points at, or the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    skip matches Some(fact) ==> out == fact,
    skip is None ==> out == 0,
))]
pub(super) fn resumed_fact(skip: Option<u32>) -> usize {
    match skip {
        Some(fact) => fact as usize,
        None => 0,
    }
}
