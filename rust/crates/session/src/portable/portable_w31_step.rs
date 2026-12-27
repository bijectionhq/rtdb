//! Which key opens a sealed portable record, and where its header ends.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a record was sealed under the active key. Any other id is looked up among the previous keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id == active))]
pub(super) fn is_active(id: u32, active: u32) -> bool {
    id == active
}

/// Where the body of a record begins, or none if the record ends inside its header.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> header <= length,
    out matches Some(at) ==> at == header && at <= length,
))]
pub(super) fn body_start(length: usize, header: usize) -> Option<usize> {
    if header <= length { Some(header) } else { None }
}
