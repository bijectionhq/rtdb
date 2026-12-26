//! When the remembered rows are all forgotten.
//!
//! `verification/verus/w28_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A row that is not among the `held` ones would be one more than the bound.
pub open spec fn overflows(held: int, known: bool, bound: int) -> bool {
    held >= bound && !known
}

/// How many rows are held after one more was added.
pub open spec fn held_after(held: int, known: bool, bound: int) -> int {
    if overflows(held, known, bound) { 1 } else if known { held } else { held + 1 }
}

}

/// Whether every row goes before one is added. A row that is `known` takes its own place, so nothing goes for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == overflows(held as int, known, bound as int),
))]
pub(super) fn forgets_all(held: usize, known: bool, bound: usize) -> bool {
    !known && bound <= held
}
