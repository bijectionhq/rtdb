//! Arrow list sharing, child layout and checked reservation sizes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charge(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn compact(scalar: bool, nulls: usize) -> bool { scalar && nulls > 0 }
pub open spec fn share(scalar: bool, null_type: bool, nulls: usize) -> bool {
    scalar && !null_type && nulls == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(base + extra),
))]
pub(crate) fn add_charge(base: usize, extra: usize) -> Option<usize> {
    if extra > usize::MAX - base { None } else { Some(base + extra) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(8 * size),
))]
pub(crate) fn field_charge(size: usize) -> Option<usize> {
    if size > usize::MAX / 8 { None } else { Some(size * 8) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(8 * size + 512),
))]
pub(crate) fn span_charge(size: usize) -> Option<usize> {
    match field_charge(size) {
        Some(bytes) => add_charge(bytes, 512),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(32 * rows + 8 * field_size + 4096),
))]
pub(crate) fn list_charge(rows: usize, field_size: usize) -> Option<usize> {
    if rows > usize::MAX / 32 { return None; }
    let Some(field) = field_charge(field_size) else { return None };
    let Some(total) = add_charge(rows * 32, field) else { return None };
    add_charge(total, 4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end <= length && same_type,
))]
pub(crate) fn span_fits(end: usize, length: usize, same_type: bool) -> bool {
    end <= length && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> interleaves && !null_type,
))]
pub(crate) fn view_layout(interleaves: bool, null_type: bool) -> bool {
    interleaves && !null_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows == length,
))]
pub(crate) fn whole_array(rows: usize, length: usize) -> bool {
    rows == length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == compact(scalar, nulls),
))]
pub(crate) fn requires_compaction(scalar: bool, nulls: usize) -> bool {
    scalar && nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= charged, out >= buffers, out == charged || out == buffers,
))]
pub(crate) fn backing_bytes(charged: usize, buffers: usize) -> usize {
    if buffers > charged { buffers } else { charged }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == rows && has_backing,
))]
pub(crate) fn share_source(length: usize, rows: usize, has_backing: bool) -> bool {
    length == rows && has_backing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == share(scalar, null_type, nulls),
))]
pub(crate) fn share_child(scalar: bool, null_type: bool, nulls: usize) -> bool {
    scalar && !null_type && nulls == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> declared || nulls > 0,
))]
pub(crate) fn nullable(declared: bool, nulls: usize) -> bool {
    declared || nulls != 0
}
