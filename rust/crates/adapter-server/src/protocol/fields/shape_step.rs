//! The shapes that the request decoders ask of their fields: a size within its limit, and two fields that need or exclude
//! each other. The Verus area `field_shape` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (size <= most)))]
pub(super) fn at_most(size: usize, most: usize) -> bool {
    size <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= size && size <= most)))]
pub(super) fn one_to(size: usize, most: usize) -> bool {
    size != 0 && at_most(size, most)
}

/// A token that a reader hands back: absent, or neither empty nor longer than any that the server issued.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (size matches Some(size) ==> 1 <= size && size <= most)))]
pub(super) fn token(size: Option<usize>, most: usize) -> bool {
    match size {
        None => true,
        Some(size) => one_to(size, most),
    }
}

/// How the presence of one field binds another.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Bound {
    Needs,
    Excludes,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first ==> match bound { Bound::Needs => second, Bound::Excludes => !second }),
))]
pub(super) fn pair(first: bool, bound: Bound, second: bool) -> bool {
    if !first {
        return true;
    }
    match bound {
        Bound::Needs => second,
        Bound::Excludes => !second,
    }
}
