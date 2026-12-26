//! Pure verified observation, metric naming, traceparent parsing, and span queue rules for `rtdb-observe`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `byte` is a valid leading byte of an RTDB metric name segment (`a`..=`z`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (b'a' <= byte && byte <= b'z'),
))]
pub fn metric_segment_first_byte_valid(byte: u8) -> bool {
    b'a' <= byte && byte <= b'z'
}

/// Whether `byte` is a valid character within an RTDB metric name segment (`a`..=`z`, `0`..=`9`, `_`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((b'a' <= byte && byte <= b'z') || (b'0' <= byte && byte <= b'9') || byte == b'_'),
))]
pub fn metric_segment_byte_valid(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || (b'0' <= byte && byte <= b'9') || byte == b'_'
}

/// Whether the segmented parts of a metric name satisfy `rtdb.<owner>.<metric...>` with valid segments.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_rtdb && owner_valid && rest_count > 0 && rest_all_valid),
))]
pub fn metric_name_parts_valid(
    is_rtdb: bool,
    owner_valid: bool,
    rest_count: usize,
    rest_all_valid: bool,
) -> bool {
    is_rtdb && owner_valid && rest_count > 0 && rest_all_valid
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn nibble_value(byte: u8) -> Option<u8> {
    if 48 <= byte <= 57 { Some((byte - 48) as u8) }
    else if 65 <= byte <= 70 { Some((byte - 55) as u8) }
    else if 97 <= byte <= 102 { Some((byte - 87) as u8) }
    else { None }
}
}

/// Decodes one ASCII hexadecimal digit to its 4-bit nibble value (`0..=15`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == nibble_value(byte),
        (b'0' <= byte && byte <= b'9') ==> out == Some((byte - b'0') as u8),
        (b'a' <= byte && byte <= b'f') ==> out == Some((byte - b'a' + 10) as u8),
        (b'A' <= byte && byte <= b'F') ==> out == Some((byte - b'A' + 10) as u8),
        !((b'0' <= byte && byte <= b'9') || (b'a' <= byte && byte <= b'f') || (b'A' <= byte && byte <= b'F'))
            ==> out is None,
        out matches Some(v) ==> v < 16,
))]
pub fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// A pair contributes a byte only when both digits decode, high digit first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> nibble_value(first) is None || nibble_value(second) is None,
        out matches Some(value) ==> value == nibble_value(first)->Some_0 * 16 + nibble_value(second)->Some_0,
))]
pub fn hex_byte(first: u8, second: u8) -> Option<u8> {
    match (hex_nibble(first), hex_nibble(second)) {
        (Some(high), Some(low)) => Some(high * 16 + low),
        _ => None,
    }
}

/// Version and flags must each decode to one byte. Version 255 is reserved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_extra && version is Some && version != Some(255u8) && flags is Some),
))]
pub fn traceparent_header_valid(version: Option<u8>, flags: Option<u8>, has_extra: bool) -> bool {
    match version {
        Some(byte) => !has_extra && byte != 0xff && flags.is_some(),
        None => false,
    }
}

/// Validates that decoded W3C trace and span identifiers are both non-zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (trace_nonzero && span_nonzero),
))]
pub fn traceparent_ids_nonzero(trace_nonzero: bool, span_nonzero: bool) -> bool {
    trace_nonzero && span_nonzero
}

/// Whether a span recorder capacity is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (capacity > 0),
))]
pub fn trace_capacity_valid(capacity: usize) -> bool {
    capacity > 0
}

/// Advances a recorder sequence counter while guaranteeing the returned identifier is never zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        prev < u64::MAX ==> out == prev + 1,
        prev == u64::MAX ==> out == 1,
))]
pub fn next_nonzero_sequence(prev: u64) -> u64 {
    if prev == u64::MAX {
        1
    } else {
        prev + 1
    }
}

/// Whether a bounded span queue accepts another completed span.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!closed && len < capacity),
))]
pub fn span_queue_accepts(closed: bool, len: usize, capacity: usize) -> bool {
    !closed && len < capacity
}

/// Clamps an unsigned trace attribute integer to `i64::MAX` for OTLP-compatible integer encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= i64::MAX as u64,
        value <= i64::MAX as u64 ==> out == value,
        value > i64::MAX as u64 ==> out == i64::MAX as u64,
))]
pub fn unsigned_attr_clamped(value: u64) -> u64 {
    if value <= i64::MAX as u64 {
        value
    } else {
        i64::MAX as u64
    }
}

/// Whether the default `CatalogMetrics::sample_step` may return the sampled rows (gauges only).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !any_non_gauge,
))]
pub fn sample_step_allows(any_non_gauge: bool) -> bool {
    !any_non_gauge
}

/// Only a nonempty tag identifies a database series. Keep the exact borrowed name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match tag {
        Some(name) => if vstd::utf8::encode_utf8(name@).len() > 0 { Some(name) } else { None },
        None => None,
    },
))]
pub fn nonempty_database_tag(tag: Option<&str>) -> Option<&str> {
    match tag {
        Some(name) if !name.as_bytes().is_empty() => Some(name),
        _ => None,
    }
}
