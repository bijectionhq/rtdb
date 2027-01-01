//! The arithmetic by which a reader finds a part of a stored section: where the directory begins, which restarts it asks for
//! next, and whether the part that it got is the one that the directory names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How far the given quarter of `between` lies from its start.
pub(super) open spec fn share(between: int, quarter: int) -> int {
    if quarter == 1 { between / 4 } else if quarter == 2 { between * 2 / 4 } else { between * 3 / 4 }
}

/// A place in the part of the directory that begins at the restart `from`.
pub(super) open spec fn within(slot: u64, from: u64) -> int { slot - from }

}

/// Where the entries of a section of `length` bytes end: before the directory of `restarts` records and the eight bytes of
/// their count. None where the entries would begin past that, and for a section without a restart.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> restarts != 0 && restarts * record + 8 + start <= length,
        out matches Some(end) ==> end + restarts * record + 8 == length,
))]
pub(super) fn entries_end(length: u64, restarts: u64, record: u64, start: u64) -> Option<u64> {
    if restarts == 0 {
        return None;
    }
    match restarts.checked_mul(record) {
        Some(table) => {
            if table <= length && length - table >= 8 && length - table - 8 >= start {
                Some(length - table - 8)
            } else {
                None
            }
        }
        None => None,
    }
}

/// Where the last record begins among `held` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> record <= held, out matches Some(at) ==> at + record == held,
))]
pub(super) fn record_start(held: usize, record: usize) -> Option<usize> {
    if record <= held { Some(held - record) } else { None }
}

/// Whether the last restart may be what it says. The only one of a section is its first entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (restarts == 1 ==> index == 0 && offset == start),
))]
pub(super) fn opens_section(restarts: u64, index: u64, offset: usize, start: usize) -> bool {
    restarts != 1 || (index == 0 && offset == start)
}

/// Whether an entry with this header shares nothing with the one before it. The lowest bit is its sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> header as int / 2 == 0))]
pub(super) fn starts_whole(header: u8) -> bool {
    header < 2
}

/// Where a key of `length` bytes ends, from the start of its restart: behind the header and the four bytes of its length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 5 + length))]
pub(super) fn key_end(length: u32) -> u64 {
    5 + length as u64
}

/// The place of the restart `slot` in a part of the directory that begins at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 0 <= within(slot, from) <= usize::MAX,
        out matches Some(place) ==> place == within(slot, from),
))]
pub(super) fn place_in(slot: u64, from: u64) -> Option<usize> {
    if slot < from || slot - from > usize::MAX as u64 { None } else { Some((slot - from) as usize) }
}

/// The byte at which the record at `place` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> place * record <= usize::MAX,
        out matches Some(at) ==> at == place * record,
))]
pub(super) fn record_at(place: usize, record: usize) -> Option<usize> {
    place.checked_mul(record)
}

/// Whether two known restarts lie so far apart that a search goes on between them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> end - offset > narrow))]
pub(super) fn is_wide(offset: u64, end: u64, narrow: u64) -> bool {
    end > offset && end - offset > narrow
}

/// The restart at the given quarter between two known ones, where one lies strictly between them there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= quarter <= 3,
    ensures
        out matches Some(probe) ==> slot < probe < next && probe == slot + share(next - slot, quarter as int),
        out is None <==> next <= slot || share(next - slot, quarter as int) == 0,
))]
pub(super) fn probe_between(slot: u64, next: u64, quarter: u64) -> Option<u64> {
    if next <= slot {
        return None;
    }
    let whole = (next - slot) / 4;
    let rest = (next - slot) % 4;
    let step = if quarter == 1 {
        whole
    } else if quarter == 2 {
        whole * 2 + rest * 2 / 4
    } else {
        whole * 3 + rest * 3 / 4
    };
    if step == 0 { None } else { Some(slot + step) }
}

/// The fences below which a search goes on: the one that lies below the range, if one does, and the last inside of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires to > 0,
    ensures
        out.0 == (if below { Some(from) } else { None::<usize> }),
        out.1 + 1 == to,
))]
pub(super) fn loose_ends(below: bool, from: usize, to: usize) -> (Option<usize>, usize) {
    (if below { Some(from) } else { None }, to - 1)
}

/// The restart before which a read of the directory ends, for a part that ends before the restart `past`. It takes that one
/// along, which says where the part ends, unless there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if past < restarts { past + 1 } else { restarts as int }),
))]
pub(super) fn directory_end(past: u64, restarts: u64) -> u64 {
    if past < restarts { past + 1 } else { restarts }
}

/// Whether a part goes on to the last entry of its section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> past == restarts))]
pub(super) fn is_last(past: u64, restarts: u64) -> bool {
    past == restarts
}

/// Whether a part stands where the directory says: from the restart at `start` to the one at `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> from == start && to == end))]
pub(super) fn stands_at(from: u64, to: u64, start: u64, end: u64) -> bool {
    from == start && to == end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= quarter <= 3,
    ensures
        out is None <==> end - offset <= narrow || next <= slot || share(next - slot, quarter as int) == 0,
        out matches Some(at) ==> slot < at < next && at == slot + share(next - slot, quarter as int),
))]
pub(super) fn wide_probe(slot: u64, next: u64, offset: u64, end: u64, narrow: u64, quarter: u64) -> Option<u64> {
    if is_wide(offset, end, narrow) { probe_between(slot, next, quarter) } else { None }
}
