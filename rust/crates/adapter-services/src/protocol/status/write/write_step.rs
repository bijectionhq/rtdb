//! When the end of a call leaves its write open.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the end of a call leaves its write open. `not_applied` says of the refusal that ended it, where there is one,
/// whether it tells that nothing was applied. An end that tells nothing leaves the write open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> not_applied == Some(true)))]
pub(super) fn leaves_open(not_applied: Option<bool>) -> bool {
    match not_applied {
        Some(not_applied) => !not_applied,
        None => true,
    }
}
