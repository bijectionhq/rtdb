//! Statement timeout conversion at the SQL and wire boundaries.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Reject invalid protobuf durations before constructing a host duration, which would carry excess nanos.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (seconds >= 0 && 0 <= nanos && nanos < 1_000_000_000),
        out matches Some(parts) ==> parts.0 == seconds && parts.1 == nanos,
))]
pub(super) fn wire_timeout(seconds: i64, nanos: i32) -> Option<(u64, u32)> {
    if seconds < 0 || nanos < 0 || nanos >= 1_000_000_000 {
        None
    } else {
        Some((seconds as u64, nanos as u32))
    }
}

/// A SQL timeout outside the microsecond range is invalid, even if it would wrap to zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) <==> number * scale > u64::MAX,
        out matches Some(micros) ==> micros == number * scale,
))]
pub(super) fn scaled_micros(number: u64, scale: u64) -> Option<u64> {
    number.checked_mul(scale)
}

/// SHOW rounds up so that a nonzero duration never appears disabled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nanos <= out * 1_000,
        out * 1_000 < nanos + 1_000,
        (out == 0) <==> (nanos == 0),
))]
pub(super) fn shown_micros(nanos: u128) -> u128 {
    let whole = nanos / 1_000;
    if nanos % 1_000 == 0 { whole } else { whole + 1 }
}
