//! Whether the log of a head has an end that decides a reserved append.
//!
//! `verification/verus/w35_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the log behind a head is closed at the last position that the head records. Only a hot segment still grows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !hot))]
pub(super) fn is_closed(hot: bool) -> bool {
    !hot
}
