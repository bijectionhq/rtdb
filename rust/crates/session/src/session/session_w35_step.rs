//! Whether a SQL statement asks for a snapshot of its own.
//!
//! `verification/verus/w35_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the basis of the session gives way to what the statement says: it names a token, a time, or both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !names_token && !names_time))]
pub(super) fn selects_snapshot(names_token: bool, names_time: bool) -> bool {
    names_token || names_time
}
