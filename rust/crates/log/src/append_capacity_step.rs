//! The monotonic clock shared by append admission, demand and the sampling window.
//! Durations enter as seconds and nanoseconds. Only the complete tick count is allowed to saturate.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn ticks(seconds: u64, fraction: u32) -> int {
    seconds * 1_000_000_000 + fraction
}

pub(crate) open spec fn bounded(nanos: int) -> int {
    if nanos > u64::MAX { u64::MAX as int } else { nanos }
}

pub(crate) open spec fn parts(nanos: u64) -> (u64, u32) {
    ((nanos / 1_000_000_000) as u64, (nanos % 1_000_000_000) as u32)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seconds * 1_000_000_000))]
fn whole_nanos(seconds: u64) -> u128 { seconds as u128 * 1_000_000_000 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ticks(seconds, fraction)))]
fn clock_ticks(seconds: u64, fraction: u32) -> u128 {
    whole_nanos(seconds) + fraction as u128
}

/// Keep the same ceiling for the clock and the whole counts derived from it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded(nanos as int)))]
pub(crate) fn clamp_ticks(nanos: u128) -> u64 {
    if nanos > u64::MAX as u128 { u64::MAX } else { nanos as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded(ticks(seconds, fraction))))]
pub(crate) fn pacing_time(seconds: u64, fraction: u32) -> u64 {
    clamp_ticks(clock_ticks(seconds, fraction))
}

/// Demand and acknowledged groups use the same completion second.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == nanos / 1_000_000_000,
    out * 1_000_000_000 <= nanos < (out + 1) * 1_000_000_000,
))]
pub(crate) fn duration_seconds(nanos: u64) -> u64 { nanos / 1_000_000_000 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == nanos % 1_000_000_000,
    out < 1_000_000_000,
))]
fn duration_fraction(nanos: u64) -> u32 { (nanos % 1_000_000_000) as u32 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == parts(nanos),
    out.1 < 1_000_000_000,
    ticks(out.0, out.1) == nanos,
))]
pub(crate) fn duration_parts(nanos: u64) -> (u64, u32) {
    #[cfg(verus_keep_ghost)]
    proof! { vstd::arithmetic::div_mod::lemma_fundamental_div_mod(nanos as int, 1_000_000_000); }
    (duration_seconds(nanos), duration_fraction(nanos))
}

/// Zero-time acknowledgements count in totals, but provide no rate or round-time observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> elapsed > 0))]
pub(crate) fn timed_sample(elapsed: u64) -> bool { elapsed != 0 }
