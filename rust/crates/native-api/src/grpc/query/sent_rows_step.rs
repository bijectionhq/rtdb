//! Ordered row traversal and the columns contributing bytes to each row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position(index: int, count: usize) -> Option<usize> {
    if 0 <= index < count { Some(index as usize) } else { None }
}

pub open spec fn contributes(bottom: bool, present: bool) -> bool {
    !bottom && present
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == contributes(bottom, present),
))]
pub(super) fn include_column(bottom: bool, present: bool) -> bool {
    present && !bottom
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match column {
        Some(c) => if bottom { None } else { Some((reader, c)) },
        None => None,
    },
))]
pub(super) fn pair<R, C>(reader: R, column: Option<C>, bottom: bool) -> Option<(R, C)> {
    match (include_column(bottom, column.is_some()), column) {
        (true, Some(c)) => Some((reader, c)),
        (false, _) | (true, None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position(index as int, count),
))]
pub(super) fn row_at(index: usize, count: usize) -> Option<usize> {
    if index < count { Some(index) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if columns == 0 { None } else { position(0, count) },
))]
pub(super) fn first_row(count: usize, columns: usize) -> Option<usize> {
    if columns == 0 { None } else { row_at(0, count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position(row as int + 1, count),
))]
pub(super) fn next_row(row: usize, count: usize) -> Option<usize> {
    if row < count { row_at(advance(row), count) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 0),
))]
pub(super) fn has_bytes(length: usize) -> bool {
    length != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes@.len() == 0 { None } else { Some(bytes) },
))]
pub(super) fn row_bytes(bytes: &[u8]) -> Option<&[u8]> {
    if has_bytes(bytes.len()) { Some(bytes) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < usize::MAX,
    ensures out as int == row as int + 1,
))]
pub(super) fn advance(row: usize) -> usize {
    row + 1
}
