//! Live header reuse, time bounds, retained charges and physical fast paths.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn same_count(headers: usize, rows: usize) -> bool { headers == rows }

    pub open spec fn reusable(counts_match: bool, layout_matches: bool) -> bool {
        counts_match && layout_matches
    }
}

/// A non-union describes the operation directly.
/// A union without a put leg contributes no document, even if another leg is a struct.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    put_leg is None ==> out == Some(op),
    put_leg is Some ==> put_leg == Some(out),
))]
pub(super) fn put_source<T>(op: T, put_leg: Option<Option<T>>) -> Option<T> {
    match put_leg {
        Some(leg) => leg,
        None => Some(op),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_count(headers, rows),
))]
pub(crate) fn headers_match(headers: usize, rows: usize) -> bool {
    headers == rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reusable(same_rows, same_layout),
))]
pub(crate) fn reuse_headers(same_rows: bool, same_layout: bool) -> bool {
    same_rows && same_layout
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if data as int + headers as int <= u64::MAX as int { data as int + headers as int } else { u64::MAX as int },
))]
pub(crate) fn batch_charge(data: u64, headers: u64) -> u64 {
    data.saturating_add(headers)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (captured || inferred || declared),
))]
pub(crate) fn include_put(captured: bool, inferred: bool, declared: bool) -> bool {
    captured || inferred || declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!any_horizon && !has_column),
))]
pub(crate) fn retry_column_unchanged(any_horizon: bool, has_column: bool) -> bool {
    !any_horizon && !has_column
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first == time && last == time),
))]
pub(crate) fn uniform_time(first: i64, last: i64, time: i64) -> bool {
    first == time && last == time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && same_metadata),
))]
pub(crate) fn canonical_field(same_type: bool, same_metadata: bool) -> bool {
    same_type && same_metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0 && rows >= 128),
))]
pub(crate) fn compressible(nulls: usize, rows: usize) -> bool {
    nulls == 0 && rows >= 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cached == requested),
))]
pub(crate) fn cached_column(cached: usize, requested: usize) -> bool {
    cached == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!keys && !positions && !origins),
))]
pub(crate) fn plain_batch(keys: bool, positions: bool, origins: bool) -> bool {
    !keys && !positions && !origins
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_schema && same_budget),
))]
pub(crate) fn joinable(same_schema: bool, same_budget: bool) -> bool {
    same_schema && same_budget
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if estimate as int * 3 + 1024 <= usize::MAX as int { Some((estimate as int * 3 + 1024) as usize) } else { None },
))]
pub(crate) fn iid_reservation(estimate: usize) -> Option<usize> {
    match estimate.checked_mul(3) {
        Some(bytes) => bytes.checked_add(1024),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == (if first < low { first } else { low }),
        out.1 == (if last > high { last } else { high }),
))]
pub(crate) fn time_span(first: i64, last: i64, low: i64, high: i64) -> (i64, i64) {
    let start = if first < low { first } else { low };
    let end = if last > high { last } else { high };
    (start, end)
}

/// Whether binary cells of `length` bytes have the declared width. No cell has a negative width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared == length,
))]
pub(crate) fn has_width(declared: i32, length: usize) -> bool {
    declared >= 0 && declared as usize == length
}

/// Whether events whose puts all match the declared types are written under those alone: there is a type and a put.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared > 0 && puts > 0,
))]
pub(crate) fn written_as_declared(declared: usize, puts: usize) -> bool {
    declared > 0 && puts > 0
}

/// Whether a batch may take the put types of an earlier one: its schema is neither captured nor declared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !captured && declared == 0,
))]
pub(crate) fn may_take_hint(captured: bool, declared: usize) -> bool {
    !captured && declared == 0
}

/// Whether the item type of a list column is the one inferred from a list of `items` binary items. No item gives the type of nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        items == 0 ==> out == nothing,
        items > 0 ==> out == binary,
))]
pub(crate) fn exact_items(items: usize, nothing: bool, binary: bool) -> bool {
    if items == 0 { nothing } else { binary }
}
