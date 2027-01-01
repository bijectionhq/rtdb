//! Flight allocation bounds, answer borrowing and ownership of the parameter schema.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allocation(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn field_charge(bytes: int) -> int { bytes * 64 + 4096 }

pub open spec fn parameter_charge(bytes: int, schema: int) -> int { bytes * 4 + schema }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(left + right),
))]
pub(crate) fn sum(left: usize, right: usize) -> Option<usize> {
    left.checked_add(right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(value * factor),
))]
pub(crate) fn product(value: usize, factor: usize) -> Option<usize> {
    value.checked_mul(factor)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(name + retained),
))]
pub(crate) fn field_size(name: usize, retained: usize) -> Option<usize> {
    sum(name, retained)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(field_charge(field as int)),
))]
pub(crate) fn field_space(field: usize) -> Option<usize> {
    match product(field, 64) {
        Some(bytes) => sum(bytes, 4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(prior + field_charge(field as int)),
))]
pub(crate) fn schema_with_field(prior: usize, field: usize) -> Option<usize> {
    match field_space(field) {
        Some(space) => sum(prior, space),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 8192,
))]
pub(crate) fn schema_base() -> usize {
    8192
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(arrays * 4),
))]
pub(crate) fn array_space(arrays: usize) -> Option<usize> {
    product(arrays, 4)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(expanded + schema),
))]
pub(crate) fn stream_space(expanded: usize, schema: usize) -> Option<usize> {
    sum(expanded, schema)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(capacity + envelope + 256),
))]
pub(super) fn encoded_space(capacity: usize, envelope: usize) -> Option<usize> {
    match sum(envelope, 256) {
        Some(overhead) => sum(capacity, overhead),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(header + body + end),
))]
pub(super) fn parameter_suffix(header: usize, body: usize, end: usize) -> Option<usize> {
    match sum(body, end) {
        Some(tail) => sum(header, tail),
        None => None,
    }
}

/// During growth the old schema buffer and the complete replacement may coexist.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(capacity + used + additional + envelope + 256),
))]
pub(super) fn parameter_peak(capacity: usize, used: usize, additional: usize, envelope: usize) -> Option<usize> {
    let total = match sum(used, additional) {
        Some(bytes) => bytes,
        None => return None,
    };
    match encoded_space(total, envelope) {
        Some(replacement) => sum(capacity, replacement),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == *old(record), *final(record) == None::<T>,
))]
pub(super) fn take_record<T>(record: &mut Option<T>) -> Option<T> {
    record.take()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining, Some(remaining)),
))]
pub(super) fn frame_hint(remaining: usize) -> (usize, Option<usize>) {
    (remaining, Some(remaining))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns > 0),
))]
pub(crate) fn writes_parameters(columns: usize) -> bool {
    columns != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!adapted && !owns),
))]
pub(crate) fn needs_schema_owner(adapted: bool, owns: bool) -> bool {
    !adapted && !owns
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_schema { Some(record) } else { None },
))]
pub(crate) fn matching_record<T>(same_schema: bool, record: T) -> Option<T> {
    if same_schema { Some(record) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!encoded && !nested && (!nullable ==> nulls == 0)),
))]
pub(crate) fn flat_field(encoded: bool, nested: bool, nullable: bool, nulls: usize) -> bool {
    !encoded && !nested && (nullable || nulls == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes >= 32768 && bytes / 8192 >= columns),
))]
pub(super) fn plan_spans(bytes: usize, columns: usize) -> bool {
    bytes >= 32 * 1024 && bytes / 8192 >= columns
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!custody && !backed && charged <= length + 4096),
))]
pub(super) fn lend_allocation(custody: bool, backed: bool, charged: usize, length: usize) -> bool {
    !custody && !backed && charged.saturating_sub(length) <= 4096
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same || snapshot),
))]
pub(super) fn related_budget(same: bool, snapshot: bool) -> bool {
    same || snapshot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (values == length && values > 0),
))]
pub(super) fn whole_body(values: usize, length: usize) -> bool {
    length != 0 && values == length
}

/// A single nonempty write must name the original slice, including its length.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(super) enum BodyProbe<'a> {
    Candidate(&'a [u8]),
    Exact,
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        count == 0 ==> out == prior,
        count > 0 ==> (out is Exact <==> (prior is Candidate && same_slice)),
        count > 0 ==> !(out is Candidate),
))]
pub(super) fn observe_write<'a>(prior: BodyProbe<'a>, count: usize, same_slice: bool) -> BodyProbe<'a> {
    if count == 0 { return prior; }
    match prior {
        BodyProbe::Candidate(_) if same_slice => BodyProbe::Exact,
        BodyProbe::Candidate(_) | BodyProbe::Exact | BodyProbe::Other => BodyProbe::Other,
    }
}
