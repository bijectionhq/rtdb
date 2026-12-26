//! Ordered range scratch bounds and Arrow projection routing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}

pub open spec fn wider(a: usize, b: int) -> int {
    if a > b { a as int } else { b }
}

pub open spec fn range_bytes(entry: usize, low: usize, high: usize) -> int {
    capped(256 + wider(low, entry as int) + wider(high, entry + 1))
}

pub open spec fn scalar_only(rows: usize, columns: usize) -> bool {
    rows == 1 || columns == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(a + b),
))]
pub(crate) fn plus(a: usize, b: usize) -> usize {
    if b > usize::MAX - a { usize::MAX } else { a + b }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(3 * bytes),
))]
pub(crate) fn triple(bytes: usize) -> usize {
    plus(plus(bytes, bytes), bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wider(endpoint, key as int),
))]
pub(crate) fn widest(endpoint: usize, key: usize) -> usize {
    if endpoint > key { endpoint } else { key }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == range_bytes(entry, low, high),
))]
pub(crate) fn range_charge(entry: usize, low: usize, high: usize) -> usize {
    let start = widest(low, entry);
    let end = widest(high, plus(entry, 1));
    plus(plus(256, start), end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(range_bytes(entry, low, high) + 4 * entry + fields),
))]
pub(crate) fn ceiling(entry: usize, low: usize, high: usize, fields: usize) -> usize {
    let base = plus(range_charge(entry, low, high), entry);
    plus(plus(base, fields), triple(entry))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 256 + name + 3 * payload <= usize::MAX,
    ensures out == 256 + name + 3 * payload,
))]
pub(crate) fn field_charge(name: usize, payload: usize) -> usize {
    256 + name + 3 * payload
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (vectorized && fields_only),
))]
pub(crate) fn projectable(vectorized: bool, fields_only: bool) -> bool {
    vectorized && fields_only
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (supported && count < 16),
))]
pub(crate) fn append_column(supported: bool, count: usize) -> bool {
    supported && count < 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scalar_only(rows, columns),
))]
pub(crate) fn scalar(rows: usize, columns: usize) -> bool {
    columns == 0 || rows == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out * 8 >= rows, out * 8 < rows + 8,
))]
pub(crate) fn bitmap_bytes(rows: u64) -> u64 {
    let full = rows / 8;
    if rows % 8 == 0 { full } else { full + 1 }
}
