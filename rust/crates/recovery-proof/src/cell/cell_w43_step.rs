//! Inclusive containment for a recovery grant and its certificate locator.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn within(same: bool, descendant: bool) -> bool {
    same || descendant
}

}

/// A strict descendant has a slash beyond the end of the directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(same && descendant),
    ensures
        out == within(same, descendant),
        (out && !same) == descendant,
))]
pub(super) fn is_within(same: bool, descendant: bool) -> bool {
    descendant || same
}
