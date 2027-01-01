//! Tree height, page capacity and Arrow block admission.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn leaf(height: u8) -> bool { height == 0 }

    pub open spec fn below(child: u8, parent: u8) -> bool { child as int + 1 == parent as int }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == leaf(height),
))]
pub(crate) fn is_leaf(height: u8) -> bool {
    height == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == below(child, parent),
))]
pub(crate) fn child_of(child: u8, parent: u8) -> bool {
    child < u8::MAX && child + 1 == parent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires height > 0,
    ensures below(out, height),
))]
pub(crate) fn child_height(height: u8) -> u8 {
    height - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if leaf(height) { leaf_rows } else { fanout },
))]
pub(crate) fn row_limit(height: u8, leaf_rows: usize, fanout: usize) -> usize {
    if height == 0 { leaf_rows } else { fanout }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0 && rows <= limit),
))]
pub(crate) fn valid_rows(rows: usize, limit: usize) -> bool {
    rows > 0 && rows <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes <= limit),
))]
pub(crate) fn cell_bytes_fit(bytes: u64, limit: u64) -> bool {
    bytes <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fields && blocks == 1 && !dictionaries && !metadata),
))]
pub(crate) fn layout_matches(fields: bool, blocks: usize, dictionaries: bool, metadata: bool) -> bool {
    fields && blocks == 1 && !dictionaries && !metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((legacy || version) && declared as int == size as int),
))]
pub(crate) fn block_matches(legacy: bool, version: bool, declared: i64, size: usize) -> bool {
    (legacy || version) && declared >= 0 && declared as u64 == size as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < rows as int <= limit as int && !variadic),
))]
pub(crate) fn batch_allowed(rows: i64, limit: usize, variadic: bool) -> bool {
    rows > 0 && rows as u64 <= limit as u64 && !variadic
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row as int + 4 <= usize::MAX as int,
    ensures out == if row as int + 4 < end { Some((row + 4) as usize) } else { None },
))]
pub(crate) fn prefetch_row(row: usize, end: usize) -> Option<usize> {
    if row + 4 < end { Some(row + 4) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls == 0),
))]
pub(super) fn dense_column(nulls: usize) -> bool {
    nulls == 0
}
