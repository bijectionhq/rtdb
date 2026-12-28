//! Counted host time rounded toward a later relay observation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn rounded(nanos: u32) -> int {
    (nanos as int + 999) / 1_000
}

pub open spec fn span(seconds: u64, nanos: u32) -> int {
    seconds as int * 1_000_000 + rounded(nanos)
}

pub open spec fn capped(us: int) -> u64 {
    if us > u64::MAX { u64::MAX } else { us as u64 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seconds as int * 1_000_000,
))]
pub(crate) fn whole_us(seconds: u64) -> u128 {
    seconds as u128 * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == nanos as int + 999,
))]
pub(crate) fn rounded_numerator(nanos: u32) -> u64 {
    nanos as u64 + 999
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rounded(nanos),
))]
pub(crate) fn fraction_us(nanos: u32) -> u64 {
    rounded_numerator(nanos) / 1_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == span(seconds, nanos),
))]
pub(crate) fn total_us(seconds: u64, nanos: u32) -> u128 {
    whole_us(seconds) + fraction_us(nanos) as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> us <= u64::MAX,
))]
pub(crate) fn fits(us: u128) -> bool {
    us <= u64::MAX as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if us <= u64::MAX { Some(us as u64) } else { None },
))]
pub(crate) fn checked_us(us: u128) -> Option<u64> {
    if fits(us) { Some(us as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match count { Some(us) => us, None => u64::MAX },
))]
pub(crate) fn on_overflow(count: Option<u64>) -> u64 {
    match count {
        Some(us) => us,
        None => u64::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(span(seconds, nanos)),
))]
pub(crate) fn counted_us(seconds: u64, nanos: u32) -> u64 {
    on_overflow(checked_us(total_us(seconds, nanos)))
}

/// True microseconds from the last observation through effective handoff, including endpoint quantization.
/// This deployment bound is independent of X-5 and the peer's signed rate.
#[cfg_attr(verus_keep_ghost, verus_spec)]
const HANDOFF_US: u64 = 1_000;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> true_us < 1_000,
        out matches Some(remaining) ==> remaining + 1_000 == true_us,
))]
pub(crate) fn after_handoff(true_us: u64) -> Option<u64> {
    if true_us < HANDOFF_US { None } else { Some(true_us - HANDOFF_US) }
}

/// The longest count that stands for no more true time than `true_us` leaves after the handoff, on a clock that runs slow by
/// at most `slowest_ppm`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (true_us >= 1_000 && slowest_ppm <= 1_000_000),
        out matches Some(count) ==> count == (true_us - 1_000) * (1_000_000 - slowest_ppm) / 1_000_000,
))]
pub(crate) fn deliverable_us(true_us: u64, slowest_ppm: u32) -> Option<u64> {
    let remaining = after_handoff(true_us)?;
    if slowest_ppm > 1_000_000 { return None; }
    let factor = 1_000_000 - slowest_ppm;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= remaining as int * factor as int <= remaining as int * 1_000_000) by (nonlinear_arith)
            requires 0 <= remaining, 0 <= factor <= 1_000_000;
    }
    Some((remaining as u128 * factor as u128 / 1_000_000) as u64)
}

/// Conversion can round a nonempty margin to zero. Neither a hop nor a release can use that count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if counted == 0 { None } else { Some(counted) },
))]
pub(crate) fn positive(counted: u64) -> Option<u64> {
    if counted > 0 { Some(counted) } else { None }
}
