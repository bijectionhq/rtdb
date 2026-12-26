//! Change-feed table admission, image columns and checked Arrow reservations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn table_count(n: usize) -> bool { 1 <= n <= 16 }

pub open spec fn bounded(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> table_count(count),
))]
pub(crate) fn allows_tables(count: usize) -> bool {
    count > 0 && count <= 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes <= 512),
))]
pub(crate) fn allows_name(bytes: usize) -> bool {
    bytes <= 512
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires parsed <= requested,
    ensures out <==> (requested == parsed),
))]
pub(crate) fn distinct(requested: usize, parsed: usize) -> bool {
    requested == parsed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(id || lower || upper),
))]
pub(crate) fn user_cell(id: bool, lower: bool, upper: bool) -> bool {
    !id && !lower && !upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes <= i32::MAX as usize { Some(bytes as i32) } else { None },
))]
pub(crate) fn binary_end(bytes: usize) -> Option<i32> {
    if bytes <= i32::MAX as usize { Some(bytes as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(held as int + name as int + value as int),
))]
pub(crate) fn field_charge(held: usize, name: usize, value: usize) -> Option<usize> {
    if name > usize::MAX - value || held > usize::MAX - (name + value) {
        None
    } else {
        Some(held + (name + value))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(4 * bytes as int),
))]
pub(crate) fn image_charge(bytes: usize) -> Option<usize> {
    if bytes <= usize::MAX / 4 { Some(bytes * 4) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(arrays as int + schema as int),
))]
pub(crate) fn stream_charge(arrays: usize, schema: usize) -> Option<usize> {
    if schema <= usize::MAX - arrays { Some(arrays + schema) } else { None }
}
