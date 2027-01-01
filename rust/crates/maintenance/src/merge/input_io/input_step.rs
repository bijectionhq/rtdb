//! The windows that a merge reads an input in, and what its bytes cost in memory.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes a ranged input reads in one request, matching the disk cache's default extent.
pub(crate) const INPUT_WINDOW_BYTES: u64 = 1_048_576;

/// What an allocation takes beside the bytes that were counted for it.
const SLACK_BYTES: usize = 65_536;

/// What the bookkeeping of one value takes beside its bytes.
const VALUE_BYTES: usize = 256;

/// The most that a merge keeps of its primary data.
const RETAINED_PRIMARY_BYTES: usize = 1_048_576;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn window_of(position: u64) -> int { position - position % 1048576 }

pub(crate) open spec fn window_length(size: u64, start: u64) -> int {
    if size - start < 1048576 { size - start } else { 1048576 }
}

pub(crate) open spec fn addressed(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}
}

/// Whether an input of `count` bytes is read whole into a budget of `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < count <= limit,
))]
pub(super) fn is_retained(count: usize, limit: usize) -> bool {
    count > 0 && count <= limit
}

/// The length of an object of `size` bytes that is read whole into a budget of `limit`, or `None` where it is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(count) => count == size && 0 < count <= limit,
        None => size == 0 || size > limit,
    },
))]
pub(super) fn retained_size(size: u64, limit: usize) -> Option<usize> {
    if size <= limit as u64 && is_retained(size as usize, limit) { Some(size as usize) } else { None }
}

/// The start of the window that holds `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window_of(position), out <= position, position - out < 1048576,
))]
pub(super) fn window_start(position: u64) -> u64 {
    position - position % INPUT_WINDOW_BYTES
}

/// The bytes of the window at `start` of an object of `size` bytes. Only the last window is shorter than the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= size,
    ensures out == window_length(size, start),
))]
pub(super) fn window_bytes(size: u64, start: u64) -> usize {
    let left = size - start;
    if left < INPUT_WINDOW_BYTES { left as usize } else { INPUT_WINDOW_BYTES as usize }
}

/// Whether a window of `count` bytes is as long as the first one, for which the reusable reservation was made.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == window_length(size, 0),
))]
pub(super) fn is_first_length(count: usize, size: u64) -> bool {
    count == window_bytes(size, 0)
}

/// Whether the bytes from `start`, where a window begins, to `end` lie in one window and within the object.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= end && end <= size && end - start <= 1048576),
))]
pub(super) fn is_in_window(start: u64, end: u64, size: u64) -> bool {
    start <= end && end <= size && end - start <= INPUT_WINDOW_BYTES
}

/// Where `at` lies in the window that begins at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= at, at - start <= 1048576,
    ensures out == at - start,
))]
pub(super) fn window_offset(start: u64, at: u64) -> usize {
    (at - start) as usize
}

/// Whether a read answers no bytes: it asks for none, or it stands at the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (asks_nothing || size <= position),
))]
pub(super) fn reads_nothing(asks_nothing: bool, position: u64, size: u64) -> bool {
    asks_nothing || position >= size
}

/// The position `offset` from `base`, where there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(at) => at == base + offset,
        None => base + offset < 0 || base + offset > u64::MAX,
    },
))]
pub(super) fn seek_from(base: u64, offset: i64) -> Option<u64> {
    if offset >= 0 {
        let up = offset as u64;
        if up <= u64::MAX - base { Some(base + up) } else { None }
    } else {
        // One less than the distance, which `i64::MIN` has as well.
        let down = (-(offset + 1)) as u64;
        if down < base { Some(base - down - 1) } else { None }
    }
}

/// Whether decoded pages point into the windows. Compressed pages have bytes of their own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (uncompressed && limit > 0),
))]
pub(super) fn lends_windows(uncompressed: bool, limit: usize) -> bool {
    uncompressed && limit != 0
}

/// What a window of `count` bytes is charged where the store allocates `allocated` for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures count <= out, allocated <= out, out == count || out == allocated,
))]
pub(super) fn window_charge(allocated: usize, count: usize) -> usize {
    if allocated < count { count } else { allocated }
}

/// Whether an Arrow file is decoded from the bytes where they lie. A dictionary is decoded into memory of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> dictionary_bytes == 0,
))]
pub(super) fn decodes_in_place(dictionary_bytes: usize) -> bool {
    dictionary_bytes == 0
}

/// `bytes` with what an allocation takes beside them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressed(bytes + 65536),
))]
pub(super) fn with_slack(bytes: usize) -> Option<usize> {
    if bytes <= usize::MAX - SLACK_BYTES { Some(bytes + SLACK_BYTES) } else { None }
}

/// What a batch of `bytes` takes when it is copied out, before its values are counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressed(2 * bytes + 65536),
))]
pub(super) fn copied_batch(bytes: usize) -> Option<usize> {
    if bytes <= usize::MAX / 2 { with_slack(bytes * 2) } else { None }
}

/// `total` with an array of `values` values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressed(total + 256 * values),
))]
pub(super) fn with_array(total: usize, values: usize) -> Option<usize> {
    if values <= (usize::MAX - total) / VALUE_BYTES { Some(total + values * VALUE_BYTES) } else { None }
}

/// What a merge with a budget of `limit` keeps of its primary data.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 1048576, out <= limit / 8, out == 1048576 || out == limit / 8,
))]
pub(super) fn retained_primary(limit: usize) -> usize {
    let share = limit / 8;
    if share < RETAINED_PRIMARY_BYTES { share } else { RETAINED_PRIMARY_BYTES }
}
