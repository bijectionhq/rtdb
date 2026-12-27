//! Which errors of a judgment are answers, and which arm a request takes.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A deadline without a retry horizon is not bounded by the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        deadline is None || horizon is None ==> out,
        deadline matches Some(end) ==> (horizon matches Some(limit) ==> (out <==> end <= limit)),
))]
pub(super) fn deadline_fits(deadline: Option<i64>, horizon: Option<i64>) -> bool {
    match (deadline, horizon) {
        (Some(end), Some(limit)) => end <= limit,
        _ => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (position <= head),
))]
pub(super) fn can_append(position: u64, head: u64) -> bool {
    position > head
}

/// Validation reads at the later clock. A write uses exactly its granted instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !validation ==> out == cut,
        validation ==> out >= cut && out >= sample && (out == sample || out == cut),
))]
pub(super) fn judgment_time(validation: bool, sample: i64, cut: i64) -> i64 {
    if validation && sample > cut { sample } else { cut }
}

/// Whether an error leaves the request undecided, so that no receipt records it: the reads were short, a protected row
/// could not be read, or the basis is not known here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> needs_reads || unknown_basis || unreadable))]
pub(super) fn is_undecided(needs_reads: bool, unreadable: bool, unknown_basis: bool) -> bool {
    needs_reads || unknown_basis || unreadable
}

/// Whether the request takes its first arm: no guard failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> failed == 0))]
pub(super) fn takes_then(failed: usize) -> bool {
    failed == 0
}
