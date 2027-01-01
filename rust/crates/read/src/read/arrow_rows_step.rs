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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (times is None || times == Some(rows)),
))]
pub(super) fn system_times(rows: usize, times: Option<usize>) -> bool {
    match times { None => true, Some(n) => n == rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if null { Some(false) } else if fits { Some(true) } else { None },
))]
pub(super) fn nested_validity(null: bool, fits: bool) -> Option<bool> {
    if null { Some(false) } else if fits { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if null { Some(false) } else if length == Some(width) { Some(true) } else { None },
))]
pub(super) fn vector_validity(null: bool, length: Option<usize>, width: usize) -> Option<bool> {
    let fits = match length { Some(n) => vector_width(n, width), None => false };
    nested_validity(null, fits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if fields == 0 { Some(rows) } else { None },
))]
pub(super) fn empty_record(fields: usize, rows: usize) -> Option<usize> {
    if fields == 0 { Some(rows) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes <= i32::MAX,
    out matches Some(offset) ==> offset == bytes,
))]
pub(super) fn key_offset(bytes: usize) -> Option<i32> {
    if bytes > i32::MAX as usize { None } else { Some(bytes as i32) }
}
