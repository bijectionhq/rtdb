//! Which files of a rewrite are published, when a held index run is stored, and which output carries an entry.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The order of two events: by time, then by version, then by ordinal.
pub open spec fn before(one: (i64, u64, u64), other: (i64, u64, u64)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && (one.1 < other.1 || (one.1 == other.1 && one.2 < other.2)))
}

pub open spec fn first_of(best: ((i64, u64, u64), usize), next: ((i64, u64, u64), usize)) -> ((i64, u64, u64), usize) {
    if before(next.0, best.0) { next } else { best }
}

pub open spec fn last_of(best: ((i64, u64, u64), usize), next: ((i64, u64, u64), usize)) -> ((i64, u64, u64), usize) {
    if before(next.0, best.0) { best } else { next }
}

}

/// Whether a job leaves out a file without a row. Only one that takes rows away can empty a file.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!horizon && !retry_floor && !dropped),
))]
pub(crate) fn drops_empty(horizon: bool, retry_floor: bool, dropped: bool) -> bool {
    horizon || retry_floor || dropped
}

/// Whether a rewrite carries index sections. One that raises the horizon derives them all again, if it can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (horizon && projects),
))]
pub(crate) fn carries_on(horizon: bool, projects: bool) -> bool {
    !horizon || !projects
}

/// The count of units that a file records. A file without one records none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        units == 0 ==> out is None,
        units > 0 ==> out == Some(units as u64),
))]
pub(crate) fn recorded_units(units: usize) -> Option<u64> {
    if units == 0 { None } else { Some(units as u64) }
}

/// The bytes that held sections may take: `most`, or an eighth of a budget too small for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= most, out <= budget / 8, out == most || out == budget / 8,
))]
pub(super) fn held_limit(most: u64, budget: u64) -> u64 {
    let share = budget / 8;
    if share < most { share } else { most }
}

/// Whether a file still owes a run of a key: for what it holds of the key, or as the one empty run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!holds && stored),
))]
pub(super) fn owes_run(holds: bool, stored: bool) -> bool {
    holds || !stored
}

/// Whether a stored run is of the key with this identity and generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_identity && generation == Some(sought)),
))]
pub(super) fn is_run_of(same_identity: bool, generation: Option<u64>, sought: u64) -> bool {
    match generation {
        Some(generation) => same_identity && generation == sought,
        None => false,
    }
}

/// Whether an entry was asserted by the commit that wrote its version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (asserts && written == version),
))]
pub(super) fn is_original(asserts: bool, written: (i64, u64), version: (i64, u64)) -> bool {
    asserts && written.0 == version.0 && written.1 == version.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before(one, other),
))]
fn precedes(one: (i64, u64, u64), other: (i64, u64, u64)) -> bool {
    if one.0 != other.0 {
        one.0 < other.0
    } else if one.1 != other.1 {
        one.1 < other.1
    } else {
        one.2 < other.2
    }
}

/// The output with the older event, and of two alike the one that comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first_of(best, next),
))]
pub(super) fn earlier(best: ((i64, u64, u64), usize), next: ((i64, u64, u64), usize)) -> ((i64, u64, u64), usize) {
    if precedes(next.0, best.0) { next } else { best }
}

/// The output with the newer event, and of two alike the one that comes last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == last_of(best, next),
))]
pub(super) fn later(best: ((i64, u64, u64), usize), next: ((i64, u64, u64), usize)) -> ((i64, u64, u64), usize) {
    if !precedes(next.0, best.0) { next } else { best }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (occupancy && !erased),
))]
pub(super) fn check_occupancy(erased: bool, occupancy: bool) -> bool {
    !erased && occupancy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match found { Some(index) => index, None => primary },
))]
pub(super) fn entry_output(found: Option<usize>, primary: usize) -> usize {
    match found { None => primary, Some(index) => index }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_and_the_last_event_are_those_of_the_library() {
        let events = [((2, 1, 0), 0), ((1, 9, 9), 1), ((1, 9, 9), 2), ((2, 1, 1), 3), ((2, 1, 1), 4), ((2, 0, 7), 5)];
        assert_eq!(events.into_iter().reduce(earlier), events.into_iter().min_by_key(|(order, _)| *order));
        assert_eq!(events.into_iter().reduce(later), events.into_iter().max_by_key(|(order, _)| *order));
    }
}
