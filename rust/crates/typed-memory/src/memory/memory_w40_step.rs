//! When two lists of versions are equal without a look at each version, and how a turn of a row counts its versions.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How two lists of versions compare before any version is read.
pub(super) enum Likeness {
    Apart,
    Same,
    /// Only the versions can tell.
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Lists differ where their masks or their lengths do. Beyond that, shared ones are the same.
pub(super) open spec fn likeness_of(same_mask: bool, len: int, other: int, shared: bool) -> Likeness {
    if !same_mask || len != other { Likeness::Apart } else if shared { Likeness::Same } else { Likeness::Unsettled }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == likeness_of(same_mask, len as int, other as int, shared)))]
pub(super) fn likeness(same_mask: bool, len: usize, other: usize, shared: bool) -> Likeness {
    if !same_mask || len != other {
        Likeness::Apart
    } else if shared {
        Likeness::Same
    } else {
        Likeness::Unsettled
    }
}

/// Whether a turn puts every version of a row anew, so that the entries of the versions held so far go first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == 0))]
pub(super) fn starts_over(first: usize) -> bool {
    first == 0
}

/// Whether no version so far was recorded before. `replaced` says that the last one was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fresh && !replaced))]
pub(super) fn stays_fresh(fresh: bool, replaced: bool) -> bool {
    fresh && !replaced
}
