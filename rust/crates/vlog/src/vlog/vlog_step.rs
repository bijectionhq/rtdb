//! Where a record of the value log goes, and which descriptors, segments and pointers stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a record of `size` bytes goes into a segment that holds `held` of `target` bytes.
pub open spec fn has_room(held: int, size: int, target: int) -> bool {
    held + size <= target
}

}

/// Whether a value stays in the index. Only one of at least the threshold enters the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len < threshold,
))]
pub(super) fn stays_inline(len: usize, threshold: usize) -> bool {
    len < threshold
}

/// Whether a pointer lies in a segment of its own unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_unit && offset < held,
))]
pub(super) fn points_into(same_unit: bool, offset: u64, held: u64) -> bool {
    same_unit && offset < held
}

/// Whether a record is the one that was asked for. Its header states both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_key && same_pointer,
))]
pub(super) fn is_asked(same_key: bool, same_pointer: bool) -> bool {
    same_key && same_pointer
}

/// The open segment of a unit and its end, where a record of `size` bytes still fits below `target`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> has_room(open.1 as int, size as int, target as int),
        out matches Some(end) ==> end == open,
))]
pub(super) fn continued(open: (u32, u64), size: u64, target: u64) -> Option<(u32, u64)> {
    if open.1 <= target && size <= target - open.1 { Some(open) } else { None }
}

/// The number of a new segment, which no segment had before, or nothing when they ran out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> last == u32::MAX,
        out matches Some(next) ==> next == last + 1,
))]
pub(super) fn next_segment(last: u32) -> Option<u32> {
    if last == u32::MAX { None } else { Some(last + 1) }
}

/// Whether a descriptor is synced and closed before another one is opened. One that is open already needs no place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> open == most && !held,
))]
pub(super) fn makes_place(open: usize, most: usize, held: bool) -> bool {
    open == most && !held
}

/// The end of a segment after a record of `size` bytes at `offset`. No file reaches the largest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= offset,
        offset + size <= u64::MAX ==> out == offset + size,
        offset + size > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn end_after(offset: u64, size: u64) -> u64 {
    if size <= u64::MAX - offset { offset + size } else { u64::MAX }
}

/// The newest segment number once `id` is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= last, out >= id, out == last || out == id,
))]
pub(super) fn newest(last: u32, id: u32) -> u32 {
    if last < id { id } else { last }
}

/// Whether a unit writes to the segment that goes, so that it has no open segment any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> head == Some(retired),
))]
pub(super) fn loses_head(head: Option<u32>, retired: u32) -> bool {
    match head {
        Some(id) => id == retired,
        None => false,
    }
}
