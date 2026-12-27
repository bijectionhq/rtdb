//! The bounds of the settings of an OTLP metrics export.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/telemetry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Minimum OTLP metrics publication interval in nanoseconds (1 ms).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_OTLP_INTERVAL_NANOS: u128 = 1_000_000;

/// Maximum OTLP metrics publication interval in nanoseconds (`i64::MAX`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_OTLP_INTERVAL_NANOS: u128 = i64::MAX as u128;

/// Whether an OTLP metrics endpoint URI is absolute, fragment-free, and ends with `/v1/metrics`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_authority && !has_hash && ends_with_metrics),
))]
pub fn otlp_uri_valid(has_authority: bool, has_hash: bool, ends_with_metrics: bool) -> bool {
    has_authority && !has_hash && ends_with_metrics
}

/// Whether an OTLP metrics interval in nanoseconds is at least 1 ms and fits signed `i64` nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nanos >= MIN_OTLP_INTERVAL_NANOS && nanos <= MAX_OTLP_INTERVAL_NANOS),
))]
pub fn otlp_interval_nanos_valid(nanos: u128) -> bool {
    nanos >= MIN_OTLP_INTERVAL_NANOS && nanos <= MAX_OTLP_INTERVAL_NANOS
}
