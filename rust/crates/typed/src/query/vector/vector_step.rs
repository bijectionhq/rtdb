//! What a vector read decides about counts and offsets: its work limits, the layout of an entry, and how a ranking may end.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a ranking that left cells unread ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Finish {
    /// No unread cell can hold a hit under the ceiling.
    Exact,
    /// The retained hits keep the recall that the request asks for.
    Approximate,
    /// The request takes no approximate answer.
    Refused,
    /// The retained hits do not keep the recall that the request asks for.
    Uncertified,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that hold one bit for each dimension.
pub open spec fn holds_bits(bytes: int, dimensions: int) -> bool {
    dimensions <= 8 * bytes < dimensions + 8
}

/// Where the id of an entry begins, after eight bytes of generation, one of depth and four for each cell of the path.
pub open spec fn after_path(depth: int) -> int {
    9 + 4 * depth
}

pub open spec fn over(examined: u64, limit: u64) -> bool {
    (examined as int) > (limit as int)
}

pub(super) open spec fn ends(excluded: bool, certified: bool, approximate: bool) -> Finish {
    if excluded {
        Finish::Exact
    } else if !approximate {
        Finish::Refused
    } else if certified {
        Finish::Approximate
    } else {
        Finish::Uncertified
    }
}

}

/// The entries that two parts of a read inspected, where the limit admits them together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held as int + local as int <= limit as int,
    out matches Some(total) ==> total as int == held as int + local as int,
))]
pub(super) fn inspected_total(held: usize, local: usize, limit: usize) -> Option<usize> {
    if held > limit || local > limit - held { None } else { Some(held + local) }
}

/// What one inspected entry adds to the covered candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    covered ==> out == 1,
    !covered ==> out == 0,
))]
pub(super) fn covered_count(covered: bool) -> usize {
    if covered { 1 } else { 0 }
}

/// Whether the second pass visits a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> covered == 0,
))]
pub(super) fn source_kept(covered: usize) -> bool {
    covered != 0
}

/// The bytes of the code of a vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures holds_bits(out as int, dimensions as int),
))]
pub(super) fn code_bytes(dimensions: usize) -> usize {
    let whole = dimensions / 8;
    if dimensions % 8 == 0 { whole } else { whole + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == after_path(depth as int),
))]
pub(super) fn id_start(depth: u8) -> usize {
    9 + 4 * (depth as usize)
}

/// Whether an entry names a row, and nothing after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id > 0 && trailing == 0,
))]
pub(super) fn entry_named(id: usize, trailing: usize) -> bool {
    id != 0 && trailing == 0
}

/// Where the covered fields of a payload end, before its code and its eight-byte tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> code as int + 8 <= payload as int,
    out matches Some(end) ==> end as int == payload as int - code as int - 8,
))]
pub(super) fn covered_end(payload: usize, code: usize) -> Option<usize> {
    if payload < 8 || payload - 8 < code { None } else { Some(payload - 8 - code) }
}

/// Whether a flat ranking already scored all the rows that it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> flat && examined == limit,
))]
pub(super) fn population_full(flat: bool, examined: u64, limit: u64) -> bool {
    flat && examined == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> over(examined, limit),
))]
pub(super) fn past_limit(examined: u64, limit: u64) -> bool {
    examined > limit
}

/// The rows that a ranking has scored once a flat place adds the most that it can.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    examined as int + place as int <= u64::MAX as int ==> out as int == examined as int + place as int,
    examined as int + place as int > u64::MAX as int ==> out == u64::MAX,
))]
pub(super) fn flat_place_limit(examined: u64, place: u64) -> u64 {
    if examined > u64::MAX - place { u64::MAX } else { examined + place }
}

/// Whether the retained hits may certify a page at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !calibrated || !bounded,
))]
pub(super) fn may_certify(calibrated: bool, bounded: bool) -> bool {
    calibrated && bounded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ends(excluded, certified, approximate),
))]
pub(super) fn finish(excluded: bool, certified: bool, approximate: bool) -> Finish {
    if excluded {
        return Finish::Exact;
    }
    if !approximate {
        return Finish::Refused;
    }
    if certified { Finish::Approximate } else { Finish::Uncertified }
}
