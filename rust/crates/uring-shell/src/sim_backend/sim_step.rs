//! Where a simulated write, tear or read ends, and when a fault or a completion comes.
//!
//! `verification/verus/w30_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `count` under a limit, where there is one.
pub open spec fn under(count: usize, limit: Option<usize>) -> usize {
    if limit is Some && limit->0 < count { limit->0 } else { count }
}

}

/// The end of a write of `length` bytes. `None` where the file has no room for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> offset + length > capacity,
        out matches Some(end) ==> end == offset + length,
))]
pub(super) fn write_end(offset: usize, length: usize, capacity: usize) -> Option<usize> {
    if offset <= capacity && length <= capacity - offset { Some(offset + length) } else { None }
}

/// The length of an image that holds `held` bytes and then takes bytes up to `end`. An image never gets shorter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= held, out >= end, out == held || out == end))]
pub(super) fn grown(held: usize, end: usize) -> usize {
    if held < end { end } else { held }
}

/// The bytes that a torn sector persists: a part of the sector from its start, neither nothing nor all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 1 <= prefix < 512 && sector * 512 + prefix <= usize::MAX,
        out matches Some(range) ==> range.0 == sector * 512 && range.1 == range.0 + prefix,
))]
pub(super) fn torn_range(sector: usize, prefix: usize) -> Option<(usize, usize)> {
    if prefix == 0 || prefix >= 512 || sector > usize::MAX / 512 {
        return None;
    }
    let start = sector * 512;
    if prefix <= usize::MAX - start { Some((start, start + prefix)) } else { None }
}

/// The countdown to the one device error after an operation, and whether this operation is the one that fails.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 <==> left == Some(0usize),
        out.0 is Some <==> left is Some && left->0 > 0,
        out.0 matches Some(next) ==> next + 1 == left->0,
))]
pub(super) fn fault_turn(left: Option<usize>) -> (Option<usize>, bool) {
    match left {
        Some(0) => (None, true),
        Some(more) => (Some(more - 1), false),
        None => (None, false),
    }
}

/// How many bytes one operation moves of `count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == under(count, limit)))]
pub(super) fn limited(count: usize, limit: Option<usize>) -> usize {
    match limit {
        Some(most) if most < count => most,
        _ => count,
    }
}

/// How many bytes a read gives of the `stored` ones behind its offset, where its buffer takes `asked`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == under(if stored < asked { stored } else { asked }, limit),
        out <= stored, out <= asked,
))]
pub(super) fn read_length(stored: usize, asked: usize, limit: Option<usize>) -> usize {
    limited(if stored < asked { stored } else { asked }, limit)
}

/// The delay that the upper half of a random word gives a completion. It is never above `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= most, out as int == ((random >> 32u64) as int) % (most + 1),
))]
pub(super) fn jitter(random: u64, most: u32) -> u32 {
    let span = most as u64 + 1;
    ((random >> 32u64) % span) as u32
}
