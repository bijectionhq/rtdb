//! How long a step that failed or changed nothing waits before it runs again.
//!
//! The first pause is given, and each later one doubles up to the longest. `verification/verus/pause_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn paused(previous: Option<u64>, first: u64, longest: u64) -> int {
    match previous {
        None => first as int,
        Some(pause) => if 2 * pause <= longest { 2 * pause } else { longest as int },
    }
}

} // verus!

/// Cap a duration at the largest delay that can be passed to Duration::from_nanos.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    nanos <= u64::MAX ==> out == nanos,
    nanos > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn bounded_nanos(nanos: u128) -> u64 {
    if nanos > u64::MAX as u128 { u64::MAX } else { nanos as u64 }
}

/// The pause after `previous`, in the unit of the three arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == paused(previous, first, longest)))]
pub(super) fn pause_after(previous: Option<u64>, first: u64, longest: u64) -> u64 {
    match previous {
        None => first,
        Some(pause) => if pause <= longest / 2 { pause * 2 } else { longest },
    }
}
