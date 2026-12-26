//! What a probed namespace identity must hold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an identity of so many bytes names anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes != 0))]
pub(super) fn names_something(bytes: usize) -> bool {
    bytes > 0
}
