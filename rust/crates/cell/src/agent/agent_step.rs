//! How often a node says that it lives, when it looks for its pool, and when it stops its visits.
//!
//! `verification/verus/w18_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a period of `nanos` is below the 100 milliseconds that a node leaves at least between two reports.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> nanos >= 100_000_000))]
pub(super) fn is_too_short(nanos: u128) -> bool { nanos < 100_000_000 }

/// Whether the node looks for its pool at the faster pace: it knows no view of it, or one that is not `complete`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> complete == Some(true)))]
pub(super) fn needs_summary(complete: Option<bool>) -> bool {
    match complete { Some(complete) => !complete, None => true }
}

/// Whether no other database is visited: the node is cancelled, or it has to exit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !cancelled && !exiting))]
pub(super) fn stops_visits(cancelled: bool, exiting: bool) -> bool { cancelled || exiting }

/// The whole minutes in `seconds`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 60 * out <= seconds, seconds < 60 * out + 60))]
pub(super) fn whole_minutes(seconds: u64) -> u64 { seconds / 60 }
