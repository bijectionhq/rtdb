//! What a covered count asks of the history of its table, and what it adds to the counters.
//!
//! `verification/verus/w31_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a history took rows over from another database, by its ancestors or by the caps of its forks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> no_ancestors && no_caps))]
pub(super) fn has_ancestry(no_ancestors: bool, no_caps: bool) -> bool {
    !no_ancestors || !no_caps
}

/// A counter after `more`. It stops at its greatest value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held + more <= u64::MAX ==> out == held + more,
    held + more > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn counted_on(held: u64, more: u64) -> u64 {
    if more <= u64::MAX - held { held + more } else { u64::MAX }
}
