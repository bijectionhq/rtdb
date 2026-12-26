//! What a read of a large run by its pages costs, and when the whole run is read instead. Verus area `w20_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A run of at most this many stored bytes is read whole.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const SMALL_RUN: u64 = 4_194_304;

/// What a read of a few bytes costs, since a page of a unit opens as one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const PAGE: u64 = 65_536;

/// The pages that the search for one range costs in a run of which nothing is known, in bytes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const SEARCH_BYTES: u64 = 1_048_576;

/// The first read of a restart takes this much, which holds nearly every key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const KEY_BYTES: u64 = 1_024;

/// A decoded run holds at most about this many times its stored bytes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const DECODED_GROWTH: u64 = 8;

/// The first piece of the front of a range. Each further one is twice as large as the one before, up to the last size.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const FIRST_PIECE: u64 = 262_144;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const LAST_PIECE: u64 = 1_048_576;

/// How the fronts of the ranges are read.
pub enum FrontPlan {
    ByPages,
    Whole,
    /// Whole where this read's memory has room, and else by pages.
    WholeWithRoom,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A count that stays at the greatest number once it is past it.
pub open spec fn capped(count: int) -> int {
    if count > u64::MAX { u64::MAX as int } else { count }
}

pub open spec fn length_of(start: u64, end: u64) -> int {
    if end > start { end - start } else { 0 }
}

/// The bytes of the pages that hold `bytes`.
pub open spec fn paged(bytes: int) -> int { ((bytes + 65_535) / 65_536) * 65_536 }

pub open spec fn small(length: u64) -> bool { length <= 4_194_304 }

pub open spec fn front_plan_of(length: u64, searches: u64) -> FrontPlan {
    if small(length) {
        FrontPlan::Whole
    } else if searches >= length {
        FrontPlan::WholeWithRoom
    } else {
        FrontPlan::ByPages
    }
}

}

/// About how many bytes the run takes when decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(length * 8),
))]
pub(crate) fn decoded_bytes(length: u64) -> u64 {
    if length > u64::MAX / DECODED_GROWTH { u64::MAX } else { length * DECODED_GROWTH }
}

/// What the searches for the ends of `ranges` ranges cost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(ranges * 1_048_576),
))]
pub(crate) fn search_bytes(ranges: u64) -> u64 {
    if ranges > u64::MAX / SEARCH_BYTES { u64::MAX } else { ranges * SEARCH_BYTES }
}

/// Whether a read of ranges goes by pages: the run is not small, and the searches cost less than it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!small(length) && searches < length),
))]
pub(crate) fn reads_pages(length: u64, searches: u64) -> bool {
    length > SMALL_RUN && searches < length
}

/// How a read of fronts goes. One without memory for the whole run goes by pages, whatever the searches cost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == front_plan_of(length, searches),
))]
pub(crate) fn front_plan(length: u64, searches: u64) -> FrontPlan {
    if length <= SMALL_RUN {
        FrontPlan::Whole
    } else if searches >= length {
        FrontPlan::WholeWithRoom
    } else {
        FrontPlan::ByPages
    }
}

/// Whether the reads by pages took as much as the whole run, and the run would fill at most a quarter of the cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (taken >= length && decoded <= cache / 4),
))]
pub(crate) fn worth_keeping(taken: u64, length: u64, decoded: u64, cache: u64) -> bool {
    taken >= length && decoded <= cache / 4
}

/// What a read of `start..end` costs, in whole pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(paged(length_of(start, end))),
))]
pub(crate) fn page_bytes(start: u64, end: u64) -> u64 {
    let length = if end > start { end - start } else { 0 };
    let pages = length / PAGE + if length % PAGE == 0 { 0 } else { 1 };
    if pages > u64::MAX / PAGE { u64::MAX } else { pages * PAGE }
}

/// `total` and the bytes of one more part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(total + length_of(start, end)),
))]
pub(crate) fn with_part(total: u64, start: u64, end: u64) -> u64 {
    let length = if end > start { end - start } else { 0 };
    if length > u64::MAX - total { u64::MAX } else { total + length }
}

/// Whether the parts are at least half of the run, which is then read whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes * 2 >= length,
))]
pub(crate) fn wants_most(bytes: u64, length: u64) -> bool {
    bytes > u64::MAX / 2 || bytes * 2 >= length
}

/// The size of the piece after one of `size` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if size * 2 > 1_048_576 { 1_048_576 } else { size * 2 },
))]
pub(crate) fn next_piece(size: u64) -> u64 {
    if size > LAST_PIECE / 2 { LAST_PIECE } else { size * 2 }
}

/// Where the first page of the run ends, and where its last one starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if length < 65_536 { length as int } else { 65_536 },
        out.1 == if length < 65_536 { 0 } else { length - 65_536 },
))]
pub(crate) fn outer_pages(length: u64) -> (u64, u64) {
    if length < PAGE { (length, 0) } else { (PAGE, length - PAGE) }
}

/// Where the first read of the restart at `offset` ends, which never passes the end of the run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if capped(offset + 1_024) < end { capped(offset + 1_024) } else { end as int },
))]
pub(crate) fn key_read_end(offset: u64, end: u64) -> u64 {
    let past = if offset > u64::MAX - KEY_BYTES { u64::MAX } else { offset + KEY_BYTES };
    if past < end { past } else { end }
}

/// Where a key of `length` bytes ends, or `None` where the run is over before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> offset + length <= end,
        out matches Some(past) ==> past == offset + length,
))]
pub(crate) fn key_end(offset: u64, length: u64, end: u64) -> Option<u64> {
    if offset > end || length > end - offset { None } else { Some(offset + length) }
}
