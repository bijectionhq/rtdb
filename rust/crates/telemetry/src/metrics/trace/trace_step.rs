//! What a recorded span charges to its budget, which attributes and spans are kept, and the numbers that OTLP takes.
//!
//! `verification/verus/w16_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `total` where a `usize` holds it, and none otherwise.
pub open spec fn held(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes == total,
        None => total > usize::MAX,
    }
}

/// The time in nanoseconds since the epoch, for a time in microseconds. A time before the epoch is the epoch.
pub open spec fn nanos_of(micros: int) -> int {
    if micros <= 0 { 0 } else { micros * 1000 }
}

}

/// The bytes that an active span is charged: its name, a full set of attribute slots, and room for the rest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, name + 4096 + slots * slot),
))]
pub(super) fn span_charge(name: usize, slots: usize, slot: usize) -> Option<usize> {
    let Some(set) = slots.checked_mul(slot) else { return None; };
    let Some(named) = set.checked_add(name) else { return None; };
    named.checked_add(4096)
}

/// The bytes that a recorder reserves for the completed spans that can wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, capacity * record + 4096),
))]
pub(super) fn queue_charge(capacity: usize, record: usize) -> Option<usize> {
    let Some(records) = capacity.checked_mul(record) else { return None; };
    records.checked_add(4096)
}

/// The bytes of the request messages and of their encoding, which are each at most `bytes` and live together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, 2 * bytes)))]
pub(super) fn payload_charge(bytes: usize) -> Option<usize> { bytes.checked_mul(2) }

/// The bytes that one attribute of an active span is charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, name + value + 256)))]
pub(super) fn attribute_charge(name: usize, value: usize) -> Option<usize> {
    let Some(both) = name.checked_add(value) else { return None; };
    both.checked_add(256)
}

/// The bytes that a value is charged: its text, or room for the text of a number or a boolean.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        text is None ==> out == 32,
        text is Some ==> text == Some(out),
))]
pub(super) fn value_length(text: Option<usize>) -> usize {
    match text { Some(length) => length, None => 32 }
}

/// A bound on a span without its name and attributes: its framed message, and its own and its parent's identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, message + trace_id + 2 * span_id),
))]
pub(super) fn span_base(message: usize, trace_id: usize, span_id: usize) -> Option<usize> {
    let Some(ids) = span_id.checked_mul(2) else { return None; };
    let Some(named) = ids.checked_add(trace_id) else { return None; };
    named.checked_add(message)
}

/// Whether a span that holds `held` attributes, of at most `most`, refuses one. It always takes a new value of one that it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        known ==> !out,
        !known ==> out == (held >= most),
))]
pub(super) fn refuses_attribute(known: bool, held: usize, most: usize) -> bool { !known && held >= most }

/// The number of dropped attributes after one more. It stops at the last one that its field holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= dropped,
        dropped < u32::MAX ==> out == dropped + 1,
))]
pub(super) fn one_more(dropped: u32) -> u32 { if dropped < u32::MAX { dropped + 1 } else { dropped } }

/// An unsigned value as the signed one that OTLP carries. One beyond that is told as the greatest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        value <= i64::MAX ==> out == value,
        value > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn signed(value: u64) -> i64 { if value <= i64::MAX as u64 { value as i64 } else { i64::MAX } }

/// Whether the queue takes one more completed span.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!closed && waiting < capacity),
))]
pub(super) fn admits(closed: bool, waiting: usize, capacity: usize) -> bool { !closed && waiting < capacity }

/// A time in the nanoseconds of OTLP, which stop at the last one that a `u64` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nanos_of(micros as int) <= u64::MAX ==> out == nanos_of(micros as int),
        nanos_of(micros as int) > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn unix_nanos(micros: i64) -> u64 {
    if micros <= 0 {
        0
    } else if micros as u64 <= u64::MAX / 1000 {
        micros as u64 * 1000
    } else {
        u64::MAX
    }
}

/// A refused attribute and a failed reservation both lose one update.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    funded ==> out == dropped,
    !funded && dropped < u32::MAX ==> out == dropped + 1,
    dropped == u32::MAX ==> out == u32::MAX,
))]
pub(super) fn after_attribute(dropped: u32, funded: bool) -> u32 {
    if funded { dropped } else { one_more(dropped) }
}
