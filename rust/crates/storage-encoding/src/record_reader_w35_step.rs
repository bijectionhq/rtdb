//! Whether the entries of a decoded record stand in their order.
//!
//! `verification/verus/w35_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `needs_order` says that there are two entries or more, and `ascends` that each may stand after the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> needs_order && !ascends))]
pub(crate) fn is_ordered(needs_order: bool, ascends: bool) -> bool {
    !needs_order || ascends
}
