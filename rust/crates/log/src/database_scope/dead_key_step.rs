//! When the head of a log may speak for the deletion of a segment key.
//!
//! `verification/verus/w28_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A restore reads the head through a private view, which can be cancelled back to its base version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !restoring))]
pub(super) fn head_is_public(restoring: bool) -> bool {
    !restoring
}
