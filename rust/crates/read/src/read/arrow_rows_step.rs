//! Pure decisions for writing rows as Arrow columns.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == width),
))]
pub(crate) fn vector_width(actual: usize, width: usize) -> bool {
    actual == width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nulls != 0),
))]
pub(crate) fn propagate_nulls(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if always { None } else { Some(from) },
))]
pub(crate) fn encoded_from(always: bool, from: i64) -> Option<i64> {
    if always { None } else { Some(from) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= after,
    ensures out as int + before as int == after as int,
))]
pub(crate) fn list_length(before: usize, after: usize) -> usize {
    after - before
}
