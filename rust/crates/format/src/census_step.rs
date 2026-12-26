//! Census declaration bounds, name alphabet and bucket selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(groups: int, counters: int, limit: int) -> bool {
    groups + counters <= limit
}

pub open spec fn bucket(found: Option<usize>, count: usize) -> usize {
    match found { Some(i) => i, None => count }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version > 0),
))]
pub(crate) fn valid_version(version: u32) -> bool {
    version > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(groups as int, counters as int, limit as int)),
))]
pub(crate) fn entries_fit(groups: usize, counters: usize, limit: usize) -> bool {
    groups <= limit && counters <= limit - groups
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0 && bytes <= limit),
))]
pub(crate) fn name_length(bytes: usize, limit: usize) -> bool {
    bytes > 0 && bytes <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (97 <= byte <= 122 || 48 <= byte <= 57 || byte == 95 || byte == 45),
))]
pub(crate) fn name_byte(byte: u8) -> bool {
    (byte >= b'a' && byte <= b'z') || (byte >= b'0' && byte <= b'9') || byte == b'_' || byte == b'-'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (schema != 0 && table != 0),
))]
pub(crate) fn names_table(schema: usize, table: usize) -> bool {
    schema != 0 && table != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (correct_field && named),
))]
pub(crate) fn valid_counter(correct_field: bool, named: bool) -> bool {
    correct_field && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && overlaps),
))]
pub(crate) fn intersects(same_table: bool, overlaps: bool) -> bool {
    same_table && overlaps
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bucket(found, count),
))]
pub(crate) fn bucket_index(found: Option<usize>, count: usize) -> usize {
    match found { Some(index) => index, None => count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0),
))]
pub(crate) fn hash_counters(count: usize) -> bool {
    count != 0
}
