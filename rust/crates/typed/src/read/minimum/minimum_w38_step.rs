//! When the walk of an ordered range for its minimum is over.
//!
//! `verification/verus/w38_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether no key is left after a prefix: nothing comes after it at all, or what does lies past the end of a bounded range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> followed && (bounded ==> !passed)))]
pub(super) fn is_exhausted(followed: bool, bounded: bool, passed: bool) -> bool {
    !followed || (bounded && passed)
}
