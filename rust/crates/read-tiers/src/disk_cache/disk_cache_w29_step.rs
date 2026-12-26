//! What a region write, a verified read and a recovery decide about positions in a file.
//!
//! `verification/verus/w29_c16_steps` mounts this file and `rust/crates/read-tiers` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The part of one block that a read asked for, and where the block ends, as positions in the object.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct BlockSpan {
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) block_end: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn later(one: int, other: int) -> int {
    if one >= other { one } else { other }
}

pub(super) open spec fn earlier(one: int, other: int) -> int {
    if one <= other { one } else { other }
}

/// The bytes of a record header before its key.
pub(super) open spec fn fixed_header() -> int { 32 }

/// Where the blocks of the record at `at` begin.
pub(super) open spec fn body_at(at: u64, key_len: u64) -> int { at + fixed_header() + key_len }

}

/// The bytes that a record takes in its region, or none if its blocks have no length or it is larger than the cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (blocks matches Some(held) && total == held + header && total <= maximum),
        out is None ==> (blocks matches Some(held) ==> held + header > maximum),
))]
pub(super) fn record_bytes(header: u64, blocks: Option<u64>, maximum: u64) -> Option<u64> {
    let Some(held) = blocks else { return None };
    if header > maximum || held > maximum - header { None } else { Some(held + header) }
}

/// After a failed write, a region that holds no earlier record goes, and one that does is closed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == 0)))]
pub(super) fn drops_failed_region(held: u64) -> bool {
    held == 0
}

/// What a read of `from..to` takes from the block that begins at `at`. The last block of a record can be short.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= length, from <= to, to <= length, at < to, block > 0, from < at + block,
    ensures
        out.block_end == earlier(length as int, at + block),
        out.start == later(from as int, at as int),
        out.end == earlier(to as int, out.block_end as int),
        at <= out.start <= out.end <= out.block_end <= length,
        at < out.block_end,
))]
pub(super) fn block_span(at: u64, block: u64, length: u64, from: u64, to: u64) -> BlockSpan {
    let block_end = if length - at <= block { length } else { at + block };
    let start = if from >= at { from } else { at };
    let end = if to <= block_end { to } else { block_end };
    BlockSpan { start, end, block_end }
}

/// Whether the bytes from `at` on can hold the fixed part of another record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at + fixed_header() <= size)))]
pub(super) fn holds_header(at: u64, size: u64) -> bool {
    at <= size && size - at >= 32
}

/// Where the blocks of a recovered record begin and end, or none if the file ends before they do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((offset, end)) ==> offset == body_at(at, key_len) && at < end <= size
            && (blocks matches Some(held) && end == offset + held),
        out is None ==> (blocks matches Some(held) ==> body_at(at, key_len) + held > size),
))]
pub(super) fn recovered_span(at: u64, key_len: u64, blocks: Option<u64>, size: u64) -> Option<(u64, u64)> {
    let Some(held) = blocks else { return None };
    if at > size || size - at < 32 {
        return None;
    }
    let left = size - at - 32;
    if key_len > left || held > left - key_len {
        return None;
    }
    let offset = at + 32 + key_len;
    Some((offset, offset + held))
}

/// The next region id after a file with `id` was found. The last id has no successor, so it moves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= next,
        id < u64::MAX ==> out == later(next as int, id + 1),
        id == u64::MAX ==> out == next,
))]
pub(super) fn region_after(next: u64, id: u64) -> u64 {
    if id < next || id == u64::MAX { next } else { id + 1 }
}

/// The tombstone that stands for a key: the newest that its log holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= read,
        held matches Some(seq) ==> out == later(seq as int, read as int),
        held is None ==> out == read,
))]
pub(super) fn standing_tombstone(held: Option<u64>, read: u64) -> u64 {
    match held {
        Some(seq) => if seq > read { seq } else { read },
        None => read,
    }
}

/// The length to cut a tombstone log back to when its end is torn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (0 < unread <= length),
        out matches Some(kept) ==> kept + unread == length,
))]
pub(super) fn torn_log_length(length: usize, unread: usize) -> Option<usize> {
    if unread == 0 || unread > length { None } else { Some(length - unread) }
}
