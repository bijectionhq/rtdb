//! The credential fence of a certificate: its end in whole microseconds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whole microseconds, rounded down.
pub(crate) open spec fn micros(seconds: u64, nanos: u32) -> int { seconds * 1_000_000 + nanos / 1_000 }

}

/// The fence of a certificate that ends `seconds` and `nanos` after the epoch, never later than that end. `None` where it is
/// past what an `i64` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(fence) => fence == micros(seconds, nanos),
        None => micros(seconds, nanos) > i64::MAX,
    },
))]
pub(crate) fn fence_micros(seconds: u64, nanos: u32) -> Option<i64> {
    if seconds > 9_223_372_036_854 {
        return None;
    }
    let fence = seconds * 1_000_000 + (nanos / 1_000) as u64;
    if fence > i64::MAX as u64 { None } else { Some(fence as i64) }
}
