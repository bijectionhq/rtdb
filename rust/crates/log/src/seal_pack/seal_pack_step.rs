//! The counts, spans and floors that a seal pack is written and read by.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a pack holds one opening for each of its `frames`, no more than `most`, and none before the segment begins.
pub open spec fn packs(frames: u64, openings: usize, most: u64, first: u64, base: u64) -> bool {
    0 < frames <= most && frames as int == openings as int && base <= first
}

/// The openings of the batch after `previous` and through `last`, counted from the one after `start`.
pub open spec fn span(start: u64, previous: u64, last: u64) -> Option<(usize, usize)> {
    if start <= previous && start <= last && previous - start <= usize::MAX && last - start <= usize::MAX {
        Some(((previous - start) as usize, (last - start) as usize))
    } else {
        None
    }
}

/// Whether the segment of a pack begins where the pack allows it. A birth stands at the base of its segment.
pub open spec fn based(birth: bool, base: u64, first: u64) -> bool {
    if birth { base == first } else { base <= first }
}

}

/// Whether an opening is as long as the shortest one of its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> least <= length,
))]
pub(super) fn opening_fits(length: u32, least: usize) -> bool {
    length as usize >= least
}

/// A length as the header states it, if it can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> length <= u32::MAX,
        out matches Some(stated) ==> stated as int == length as int,
))]
pub(super) fn stated(length: usize) -> Option<u32> {
    if length <= u32::MAX as usize { Some(length as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> packs(frames, openings, most, first, base),
))]
pub(super) fn pack_admitted(frames: u64, openings: usize, most: u64, first: u64, base: u64) -> bool {
    frames != 0 && frames <= most && frames == openings as u64 && first >= base
}

/// How far `at` lies after `start`, if it does and an index can say so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start <= at && at - start <= usize::MAX,
        out matches Some(distance) ==> start + distance == at,
))]
pub(super) fn distance(start: u64, at: u64) -> Option<usize> {
    if at < start || at - start > usize::MAX as u64 { None } else { Some((at - start) as usize) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == span(start, previous, last),
))]
pub(super) fn batch_span(start: u64, previous: u64, last: u64) -> Option<(usize, usize)> {
    match (distance(start, previous), distance(start, last)) {
        (Some(from), Some(end)) => Some((from, end)),
        _ => None,
    }
}

/// Whether a batch ends before `position`. Bytes that are no seal end nowhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last matches Some(end) && end < position),
))]
pub(super) fn ends_before(last: Option<u64>, position: u64) -> bool {
    match last { Some(end) => end < position, None => false }
}

/// Where the seals from the owner of a position on begin, if one of the `count` seals is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> first < count,
        out matches Some(at) ==> at == first,
))]
pub(super) fn owner_at(first: usize, count: usize) -> Option<usize> {
    if first < count { Some(first) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (birth ==> base == first),
))]
pub(super) fn birth_at_base(birth: bool, base: u64, first: u64) -> bool {
    !birth || base == first
}

/// Where the header of a pack of `length` bytes ends, if the pack holds a whole one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> header <= length,
        out matches Some(end) ==> end as int == header as int,
))]
pub(super) fn header_end(length: usize, header: u64) -> Option<usize> {
    if header <= length as u64 { Some(header as usize) } else { None }
}
