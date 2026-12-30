//! Bounds, page sizes and column routing for gap patches.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn allocation(count: usize, width: usize, extra: usize) -> Option<usize> {
    match fits(count as int * width as int) {
        Some(bytes) => fits(bytes as int + extra as int),
        None => None,
    }
}

pub open spec fn capacity(rows: Option<usize>) -> int {
    match rows { None => 1, Some(n) => 3 * n }
}

pub open spec fn done(input: bool, spans: usize) -> bool {
    !input && spans == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(8 * (value as int + zone as int) + 16384),
))]
pub(crate) fn parameter_bytes(value: usize, zone: usize) -> Option<usize> {
    match value.checked_add(zone) {
        Some(total) => scaled_bytes(total, 8, 16384),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(count, width, extra),
))]
pub(crate) fn scaled_bytes(count: usize, width: usize, extra: usize) -> Option<usize> {
    match count.checked_mul(width) {
        Some(bytes) => bytes.checked_add(extra),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(capacity(rows)),
))]
pub(crate) fn span_capacity(rows: Option<usize>) -> Option<usize> {
    match rows {
        Some(n) => n.checked_mul(3),
        None => Some(1),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fits(48 * spans as int + 1024) {
        Some(fixed) => allocation(columns, width, fixed),
        None => None,
    },
))]
pub(crate) fn output_bytes(columns: usize, width: usize, spans: usize) -> Option<usize> {
    match scaled_bytes(spans, 48, 1024) {
        Some(fixed) => scaled_bytes(columns, width, fixed),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (from < to),
))]
pub(crate) fn valid_interval(from: i64, to: i64) -> bool {
    from < to
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper && missing),
))]
pub(crate) fn open_end(upper: bool, missing: bool) -> bool {
    upper && missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid && zoned),
))]
pub(crate) fn direct_time(valid: bool, zoned: bool) -> bool {
    valid && zoned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> done(input, spans),
))]
pub(crate) fn finished(input: bool, spans: usize) -> bool {
    spans == 0 && !input
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if position == document { input } else { None },
))]
pub(crate) fn gather_document<T>(position: usize, document: usize, input: Option<T>) -> Option<T> {
    if position == document { input } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match source { Some(row) => Some((0usize, row)), None => None },
))]
pub(crate) fn document_row(source: Option<usize>) -> Option<(usize, usize)> {
    match source {
        Some(row) => Some((0, row)),
        None => None,
    }
}
