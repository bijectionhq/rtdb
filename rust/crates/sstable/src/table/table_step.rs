//! Where the parts of a table lie, which index entries stand, and which keys a scan yields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the key of a cursor lies against the bounds of a scan.
#[derive(Clone, Copy)]
pub(super) enum Place {
    Before,
    Within,
    Past,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The least bytes that a block of `rows` rows takes when its last key has `key` bytes. Even with maximal sharing, the bytes of
/// that key occur among the suffixes. Each row also has at least three header bytes.
pub open spec fn floor_bytes(rows: int, key: int) -> int {
    32 + 4 * (1 + (rows + 15) / 16) + 3 * rows + key
}

/// Whether the bytes from `offset` on, `len` of them, all have an address of 32 bits.
pub open spec fn addressed(offset: int, len: int) -> bool {
    offset + len <= u32::MAX
}

}

/// The place and the size of a part as the file states them, or nothing where 32 bits do not reach its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> addressed(offset as int, len as int),
        out matches Some(part) ==> part.0 == offset && part.1 == len,
))]
pub(super) fn part(offset: usize, len: usize) -> Option<(u32, u32)> {
    let most = u32::MAX as usize;
    if offset <= most && len <= most - offset {
        Some((offset as u32, len as u32))
    } else {
        None
    }
}

/// Whether what follows an offset is as long as its handle says, so that there is no gap and no overlap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == stated,
))]
pub(super) fn fills(found: usize, stated: u32) -> bool {
    found == stated as usize
}

/// Whether every offset of a file has an address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> addressed(0, len as int),
))]
pub(super) fn is_addressable(len: usize) -> bool {
    len <= u32::MAX as usize
}

/// Whether a refused entry goes into a new block. An empty block that is too small for it means that no block holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> full && !empty,
))]
pub(super) fn starts_block(full: bool, empty: bool) -> bool {
    full && !empty
}

/// Whether a block holds the rows and ends at the key that the index names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows == stated && same_last,
))]
pub(super) fn is_as_indexed(rows: usize, stated: u32, same_last: bool) -> bool {
    rows == stated as usize && same_last
}

/// Whether a key keeps the order of the blocks. `above` says whether it is above the last key before it, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> above != Some(false),
))]
pub(super) fn keeps_order(above: Option<bool>) -> bool {
    match above {
        Some(above) => above,
        None => true,
    }
}

/// The least bytes that a block of `rows` rows takes when its last key has `key` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floor_bytes(rows as int, key as int),
))]
pub(super) fn least_bytes(rows: u32, key: u32) -> u64 {
    let rows = rows as u64;
    32 + 4 * (1 + (rows + 15) / 16) + 3 * rows + key as u64
}

/// Whether an index entry names a possible block: the one that starts where the block before it ended, `at`, of a size between
/// the `least` that its rows take and the `most` that a block has, with a row in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offset == at && least <= size && size <= most && rows > 0,
))]
pub(super) fn names_block(offset: u32, at: usize, size: u32, least: u64, most: usize, rows: u32) -> bool {
    offset as usize == at && size as u64 >= least && size as usize <= most && rows != 0
}

/// The rows of the blocks so far with those of one more, or nothing where no table has so many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> total + rows <= u64::MAX,
        out matches Some(sum) ==> sum == total + rows,
))]
pub(super) fn counted(total: u64, rows: u32) -> Option<u64> {
    if total <= u64::MAX - rows as u64 {
        Some(total + rows as u64)
    } else {
        None
    }
}

/// Whether the index covers the data to its end and counts the rows that the footer states.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == 0 && total == stated,
))]
pub(super) fn is_covered(left: usize, total: u64, stated: u64) -> bool {
    left == 0 && total == stated
}

/// Where a key lies in a scan of `[start, end)`. The end comes first, because nothing follows a key at or past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Past <==> from_end,
        out is Within <==> from_start && !from_end,
        out is Before <==> !from_start && !from_end,
))]
pub(super) fn place(from_start: bool, from_end: bool) -> Place {
    if from_end {
        Place::Past
    } else if from_start {
        Place::Within
    } else {
        Place::Before
    }
}

/// Whether a scan is over after a step: it found no entry, or it failed. `read` says whether the step gave an entry, if it gave anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> read != Some(true),
))]
pub(super) fn is_over(read: Option<bool>) -> bool {
    match read {
        Some(entry) => !entry,
        None => true,
    }
}
