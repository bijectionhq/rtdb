//! When a page that is missing is lost.
//!
//! `verification/verus/w38_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a missing page is lost. `stood` says whether the head is still the one that named the page, and is `None` if the
/// head can not be read, which decides nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stood == Some(true)))]
pub(super) fn is_lost(stood: Option<bool>) -> bool {
    match stood {
        Some(stood) => stood,
        None => false,
    }
}
