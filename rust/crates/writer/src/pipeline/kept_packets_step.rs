//! Which committed packets stay in memory, and how they fall into packs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Records per pack.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PACK_RECORDS: u64 = 256;

/// The bytes at which a pack closes with fewer records.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PACK_BYTES: usize = 16 << 20;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn holds(first: u64, last: u64, at: u64) -> bool { first <= at <= last }

pub open spec fn room(limit: usize, incoming: usize) -> Option<usize> {
    if incoming <= limit { Some((limit - incoming) as usize) } else { None }
}

pub open spec fn next(last: u64, first: u64) -> bool { last + 1 == first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(first, last, at)))]
pub(crate) fn contains(first: u64, last: u64, at: u64) -> bool { first <= at && at <= last }

/// What the frames in memory may take before `incoming` joins them. `None` where it does not fit alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == room(limit, incoming)))]
pub(crate) fn remaining(limit: usize, incoming: usize) -> Option<usize> {
    if incoming > limit { None } else { Some(limit - incoming) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (available < held)))]
pub(crate) fn evict(held: usize, available: usize) -> bool { held > available }

/// Whether a packet can be forgotten whole. Before the archive has it, its proof exists nowhere else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (last <= archived)))]
pub(crate) fn forgettable(last: u64, archived: u64) -> bool { last <= archived }

/// Whether the packet that begins at `first` continues the one that ends at `last`. Only such packets share a pack.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(last, first)))]
pub(crate) fn continues(last: u64, first: u64) -> bool { last < first && first - last == 1 }

/// Whether a pack takes no more packets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (records >= PACK_RECORDS || bytes >= PACK_BYTES)))]
pub(crate) fn full(records: u64, bytes: usize) -> bool { records >= PACK_RECORDS || bytes >= PACK_BYTES }

/// Whether the pack that holds `start` to `end` holds the packet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (holds(start, end, first) && holds(start, end, last))))]
pub(crate) fn covered(first: u64, last: u64, start: u64, end: u64) -> bool {
    contains(start, end, first) && contains(start, end, last)
}
