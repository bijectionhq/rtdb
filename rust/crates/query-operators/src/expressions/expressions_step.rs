//! Which columns a projection shares with its input, what the shared pages cost, and how a filter goes through its rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn blocks(rows: usize) -> int {
    if rows % 8 == 0 { rows as int / 8 } else { rows as int / 8 + 1 }
}

pub(super) open spec fn slots(count: usize, size: usize) -> int { count * size + 256 }
}

/// Whether a column gives its own values: it has the type that was asked, bare or as the value of a `Maybe`, which is not
/// `Nothing`, and every reader finds its values in one layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ((same || wrapped) && !nothing && stable)))]
pub(super) fn reads_in_place(same: bool, wrapped: bool, nothing: bool, stable: bool) -> bool {
    (same || wrapped) && !nothing && stable
}

/// Whether the columns of a record are those of its type, and no row of it is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!nullable && fields == columns)))]
pub(super) fn record_fits(nullable: bool, fields: usize, columns: usize) -> bool {
    !nullable && fields == columns
}

/// Whether a column can stand in a record as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_type && stable && same_storage && same_metadata)))]
pub(super) fn child_stands(same_type: bool, stable: bool, same_storage: bool, same_metadata: bool) -> bool {
    same_type && stable && same_storage && same_metadata
}

/// Whether a field of a record can be shared as a column: a plain value in the storage that was asked, and without a null
/// where the column admits none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (copyable && same_storage && same_metadata && (nullable || (record_nulls == 0 && field_nulls == 0))),
))]
pub(super) fn field_stands(
    copyable: bool, same_storage: bool, same_metadata: bool, nullable: bool, record_nulls: usize, field_nulls: usize,
) -> bool {
    copyable && same_storage && same_metadata && (nullable || (record_nulls == 0 && field_nulls == 0))
}

/// The charge of a record of shared columns: its field and type, `width` bytes for each column, and 512.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == field + logical + columns * width + 512,
    out is None <==> field + logical + columns * width + 512 > usize::MAX,
))]
pub(super) fn record_bytes(field: usize, logical: usize, columns: usize, width: usize) -> Option<usize> {
    let children = match columns.checked_mul(width) {
        Some(children) => children,
        None => return None,
    };
    let described = match field.checked_add(logical) {
        Some(described) => described,
        None => return None,
    };
    match described.checked_add(children) {
        Some(bytes) => bytes.checked_add(512),
        None => None,
    }
}

/// The charge of a shared field: its field and type, one bit for each row, and 512.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == field + logical + blocks(rows) + 512,
    out is None <==> field + logical + blocks(rows) + 512 > usize::MAX,
))]
pub(super) fn field_bytes(field: usize, logical: usize, rows: usize) -> Option<usize> {
    let whole = rows / 8;
    let bits = if rows % 8 == 0 { whole } else { whole + 1 };
    let described = match field.checked_add(logical) {
        Some(described) => described,
        None => return None,
    };
    match described.checked_add(bits) {
        Some(bytes) => bytes.checked_add(512),
        None => None,
    }
}

/// The charge of `count` slots of `size` bytes and what describes them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == slots(count, size),
    out is None <==> slots(count, size) > usize::MAX,
))]
pub(super) fn slot_bytes(count: usize, size: usize) -> Option<usize> {
    match count.checked_mul(size) {
        Some(bytes) => bytes.checked_add(256),
        None => None,
    }
}

/// The charge of the batches that wait for their turn. One that no budget can say is the greatest, which every budget refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if slots(batches, size) <= usize::MAX { slots(batches, size) } else { usize::MAX as int },
))]
pub(super) fn queue_bytes(batches: usize, size: usize) -> usize {
    match slot_bytes(batches, size) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// The stages from `from` to `to` among those that are measured, or `None` where the first one is past them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(span) ==> span.0 == from && span.0 <= span.1 && span.1 <= measured && span.1 <= to
        && (span.1 == to || span.1 == measured),
    out is None <==> from > to || from > measured,
))]
pub(super) fn stage_span(from: usize, to: usize, measured: usize) -> Option<(usize, usize)> {
    let end = if to <= measured { to } else { measured };
    if from <= end { Some((from, end)) } else { None }
}

/// Whether one window holds all candidates, so that they need no copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> candidates <= most))]
pub(super) fn one_window(candidates: usize, most: usize) -> bool {
    candidates <= most
}

/// The end of the window that begins at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= candidates,
    ensures
        start <= out <= candidates,
        out - start <= most,
        out == candidates || out == start + most,
))]
pub(super) fn window_end(start: usize, candidates: usize, most: usize) -> usize {
    let left = candidates - start;
    if left <= most { candidates } else { start + most }
}

/// Whether a window is the answer as it stands: the predicate kept every candidate, and every row of the batch has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kept == candidates && groups == rows)))]
pub(super) fn answers_whole(kept: usize, candidates: usize, groups: usize, rows: usize) -> bool {
    kept == candidates && groups == rows
}
