//! Certificate renewal jitter and reporting thresholds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn retry_span(pause: int) -> int { pause / 2 }
pub open spec fn renewal_span(third: int) -> int { third / 4 }
pub open spec fn failing(count: u32) -> bool { count != 0 }
pub open spec fn alarm(count: u32, overdue: bool) -> bool { failing(count) && overdue }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if duration <= u64::MAX { duration as int } else { u64::MAX as int },
))]
pub(crate) fn micros(duration: u128) -> u64 {
    if duration > u64::MAX as u128 { u64::MAX } else { duration as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retry_span(longest as int),
))]
pub(crate) fn retry_jitter(longest: u64) -> u64 {
    longest / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == renewal_span(third as int),
))]
pub(crate) fn renewal_jitter(third: u64) -> u64 {
    third / 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seed ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15u64)),
))]
pub(crate) fn salted(seed: u64, salt: u64) -> u64 {
    seed ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((value ^ (value >> 30u64)).wrapping_mul(0xBF58_476D_1CE4_E5B9u64)),
))]
pub(crate) fn mix_first(value: u64) -> u64 {
    (value ^ (value >> 30u64)).wrapping_mul(0xBF58_476D_1CE4_E5B9u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((value ^ (value >> 27u64)).wrapping_mul(0x94D0_49BB_1331_11EBu64)),
))]
pub(crate) fn mix_second(value: u64) -> u64 {
    (value ^ (value >> 27u64)).wrapping_mul(0x94D0_49BB_1331_11EBu64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value ^ (value >> 31u64)),
))]
pub(crate) fn finalize(value: u64) -> u64 {
    value ^ (value >> 31u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value >> 11u64),
))]
pub(crate) fn fraction_bits(value: u64) -> u64 {
    value >> 11u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> failing(failures),
))]
pub(crate) fn is_failing(failures: u32) -> bool {
    failures > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> alarm(failures, overdue),
))]
pub(crate) fn should_alarm(failures: u32, overdue: bool) -> bool {
    is_failing(failures) && overdue
}
