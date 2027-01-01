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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(last <= archived && !held)),
))]
pub(super) fn retain_commit(held: bool, last: u64, archived: u64) -> bool { held || !forgettable(last, archived) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (archived < last <= through),
))]
pub(super) fn owed_through(last: u64, archived: u64, through: u64) -> bool { last <= through && !forgettable(last, archived) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(following matches Some(first) && next(last, first)) || records >= PACK_RECORDS || bytes >= PACK_BYTES),
))]
pub(super) fn close_pack(last: u64, following: Option<u64>, records: u64, bytes: usize) -> bool {
    match following {
        None => true,
        Some(first) => !continues(last, first) || full(records, bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if archived >= through { archived } else { through }),
))]
pub(super) fn archive_frontier(archived: u64, through: u64) -> u64 { if through > archived { through } else { archived } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(short || end != count)),
))]
pub(super) fn needs_full_pack(short: bool, end: usize, count: usize) -> bool { !short && end == count }

/// Only the last pack can wait for more packets, and only where a short one is not asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!(short || end != count || records >= PACK_RECORDS || bytes >= PACK_BYTES)),
))]
pub(super) fn waits_to_fill(short: bool, end: usize, count: usize, records: u64, bytes: usize) -> bool {
    needs_full_pack(short, end, count) && !full(records, bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first <= last, last - first < u64::MAX,
    ensures out as int == last - first + 1,
))]
pub(super) fn record_count(first: u64, last: u64) -> u64 { last - first + 1 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first as int + index as int <= u64::MAX,
    ensures out as int == first as int + index as int,
))]
pub(super) fn frame_position(first: u64, index: usize) -> u64 { first + index as u64 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> last > retired && !indexed,
))]
pub(super) fn needs_index(last: u64, retired: u64, indexed: bool) -> bool {
    !indexed && retired < last
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_record_counts_and_retirement_is_inclusive() {
        assert_eq!(record_count(1, u64::MAX), u64::MAX);
        assert_eq!(record_count(8, 8), 1);
        assert_eq!(frame_position(u64::MAX - 2, 2), u64::MAX);
        assert!(!needs_index(8, 8, false));
        assert!(!needs_index(9, 8, true));
        assert!(needs_index(9, 8, false));
    }
}
