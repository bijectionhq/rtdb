//! Pure verified decision steps and state machines for `rtdb-host::config`.
//!
//! Covers positive count validation, default compaction thread calculation,
//! analytical mode and endpoint URI validation, OTLP URI and interval bounds,
//! positive duration checks, CA certificate bundle size bounds, statement timeout
//! filtering, ISO-8601 duration component presence and fraction scaling, Flight SQL
//! mount presence, non-negative duration splitting, and cache ratio bounds.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/host` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum PEM bundle byte length accepted by `caCertificate` (64 KiB).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CA_CERT_BYTES: usize = 64 * 1024;

/// Minimum OTLP metrics publication interval in nanoseconds (1 ms).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MIN_OTLP_INTERVAL_NANOS: u128 = 1_000_000;

/// Maximum OTLP metrics publication interval in nanoseconds (`i64::MAX`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_OTLP_INTERVAL_NANOS: u128 = i64::MAX as u128;

/// Pure tag mirroring `AnalyticalReaderMode`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AnalyticalModeTag {
    ReadWrite,
    StatelessReader,
}

/// Pure tag mirroring how `flightSql` was supplied in node configuration.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FlightSqlKind {
    DefaultSettings,
    Unmounted,
    Configured,
}

/// Validates a strictly positive signed 64-bit configuration count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> value > 0i64 && v as int == value as int,
        out is None ==> value <= 0i64,
))]
pub fn positive_i64(value: i64) -> Option<u64> {
    if value > 0 {
        Some(value as u64)
    } else {
        None
    }
}

/// Default compaction thread count from available parallelism: half the processors, at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize,
        parallelism >= 2usize ==> out == parallelism / 2usize,
        parallelism < 2usize ==> out == 1usize,
))]
pub fn default_compaction_threads_for(parallelism: usize) -> usize {
    let half = parallelism / 2;
    if half >= 1 {
        half
    } else {
        1
    }
}

/// Whether an analytical mode tag represents a disaggregated stateless reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mode is StatelessReader),
))]
pub fn analytical_mode_is_reader(mode: AnalyticalModeTag) -> bool {
    match mode {
        AnalyticalModeTag::StatelessReader => true,
        AnalyticalModeTag::ReadWrite => false,
    }
}

/// Whether an analytical endpoint URI string is non-empty and has no surrounding whitespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_empty && trimmed_eq),
))]
pub fn analytical_endpoint_text_valid(is_empty: bool, trimmed_eq: bool) -> bool {
    !is_empty && trimmed_eq
}

/// Whether parsed analytical endpoint URI components meet scheme, host, and cleanliness rules.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (scheme_ok && has_host && username_empty && !has_password && !has_query && !has_fragment),
))]
pub fn analytical_endpoint_parts_valid(
    scheme_ok: bool,
    has_host: bool,
    username_empty: bool,
    has_password: bool,
    has_query: bool,
    has_fragment: bool,
) -> bool {
    scheme_ok && has_host && username_empty && !has_password && !has_query && !has_fragment
}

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

/// Whether a duration represented by `(secs, subsec_nanos)` is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (secs > 0u64 || subsec_nanos > 0u32),
))]
pub fn duration_is_positive(secs: u64, subsec_nanos: u32) -> bool {
    secs > 0 || subsec_nanos > 0
}

/// Whether a CA certificate PEM bundle fits within the 64 KiB configuration limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len <= MAX_CA_CERT_BYTES,
))]
pub fn ca_bundle_size_valid(len: usize) -> bool {
    len <= MAX_CA_CERT_BYTES
}

/// Whether a configured `statementTimeout` is retained (zero disables the timeout).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_zero,
))]
pub fn statement_timeout_kept(is_zero: bool) -> bool {
    !is_zero
}

/// Whether an ISO-8601 duration has at least one component and, if `T` is present, at least one time component.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((has_days || has_hours || has_mins || has_secs)
            && (!has_t || has_hours || has_mins || has_secs)),
))]
pub fn duration_components_present(
    has_days: bool,
    has_hours: bool,
    has_mins: bool,
    has_secs: bool,
    has_t: bool,
) -> bool {
    let any = has_days || has_hours || has_mins || has_secs;
    let time_ok = !has_t || has_hours || has_mins || has_secs;
    any && time_ok
}

/// Nanosecond multiplier for a fractional-second digit count in `1..=9`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        digits == 1usize ==> out == Some(100_000_000u64),
        digits == 9usize ==> out == Some(1u64),
        (digits == 0usize || digits > 9usize) ==> (out is None),
        (1usize <= digits && digits <= 9usize) ==> (out is Some && out->0 >= 1u64 && out->0 <= 100_000_000u64),
))]
pub fn duration_fraction_scale(digits: usize) -> Option<u64> {
    match digits {
        1 => Some(100_000_000),
        2 => Some(10_000_000),
        3 => Some(1_000_000),
        4 => Some(100_000),
        5 => Some(10_000),
        6 => Some(1_000),
        7 => Some(100),
        8 => Some(10),
        9 => Some(1),
        _ => None,
    }
}

/// Classifies the `flightSql` configuration entry into default, explicitly null (unmounted), or configured.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_field ==> (out is DefaultSettings),
        (has_field && is_null) ==> (out is Unmounted),
        (has_field && !is_null) ==> (out is Configured),
))]
pub fn flight_sql_presence(has_field: bool, is_null: bool) -> FlightSqlKind {
    if !has_field {
        FlightSqlKind::DefaultSettings
    } else if is_null {
        FlightSqlKind::Unmounted
    } else {
        FlightSqlKind::Configured
    }
}

/// Splits non-negative signed nanoseconds into `(seconds, subsec_nanos)` for `std::time::Duration`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((secs, frac)) ==>
            nanos >= 0i128
            && frac < 1_000_000_000u32
            && secs as int * 1_000_000_000 + frac as int == nanos as int,
        out is None ==> nanos < 0i128 || nanos / 1_000_000_000 > u64::MAX as int,
))]
pub fn non_negative_duration_nanos_parts(nanos: i128) -> Option<(u64, u32)> {
    if nanos < 0 {
        return None;
    }
    let secs = nanos / 1_000_000_000i128;
    let frac = nanos % 1_000_000_000i128;
    if secs > u64::MAX as i128 {
        return None;
    }
    Some((secs as u64, frac as u32))
}

/// Whether a cache ratio satisfies `(0, 1]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_gt_zero && is_le_one),
))]
pub fn ratio_bounds_valid(is_gt_zero: bool, is_le_one: bool) -> bool {
    is_gt_zero && is_le_one
}
