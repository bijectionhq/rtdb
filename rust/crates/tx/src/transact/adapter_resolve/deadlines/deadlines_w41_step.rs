//! Which erase can empty a row without saying so itself.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `typed`: the table holds typed rows. `ends_visible`: the erase takes the visible version, and its effect tells that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !typed || ends_visible))]
pub(super) fn may_empty(typed: bool, ends_visible: bool) -> bool {
    typed && !ends_visible
}
