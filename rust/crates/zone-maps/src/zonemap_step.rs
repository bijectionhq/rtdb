//! What a block's summary proves: which labels every row and any row has, and when no row can match.
//!
//! `verification/verus/w30_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One end of a query's interval against the extrema of a column.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum End {
    /// The interval is unbounded here.
    Free,
    /// The literal is of another type than the column, so it says nothing about the values.
    Alien,
    /// Whether the end lies on the near side of the extremum.
    Bounded(bool),
}

/// Where the plan puts a block.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Route {
    Uncleared,
    OutOfRange,
    Scan,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each requirement is in the clearance.
pub(super) open spec fn covered(required: Seq<u64>, clearance: Seq<u64>) -> bool {
    &&& required[0] & !clearance[0] == 0
    &&& required[1] & !clearance[1] == 0
    &&& required[2] & !clearance[2] == 0
    &&& required[3] & !clearance[3] == 0
}

/// Whether an end shows that every value lies outside the interval.
pub(super) open spec fn excludes(end: End) -> bool {
    end == End::Bounded(false)
}

} // verus!

/// Whether a clearance holds each requirement.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(required@, clearance@)))]
pub(super) fn covers(required: &[u64; 4], clearance: &[u64; 4]) -> bool {
    (required[0] & !clearance[0]) == 0
        && (required[1] & !clearance[1]) == 0
        && (required[2] & !clearance[2]) == 0
        && (required[3] & !clearance[3]) == 0
}

/// The labels that every row has, with one row more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@[0] == common@[0] & row@[0],
    out@[1] == common@[1] & row@[1],
    out@[2] == common@[2] & row@[2],
    out@[3] == common@[3] & row@[3],
))]
pub(super) fn common_labels(common: &[u64; 4], row: &[u64; 4]) -> [u64; 4] {
    [common[0] & row[0], common[1] & row[1], common[2] & row[2], common[3] & row[3]]
}

/// The labels that any row has, with one row more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@[0] == any@[0] | row@[0],
    out@[1] == any@[1] | row@[1],
    out@[2] == any@[2] | row@[2],
    out@[3] == any@[3] | row@[3],
))]
pub(super) fn union_labels(any: &[u64; 4], row: &[u64; 4]) -> [u64; 4] {
    [any[0] | row[0], any[1] | row[1], any[2] | row[2], any[3] | row[3]]
}

/// A column states a value for each row of its block.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> values == rows))]
pub(super) fn is_whole(values: usize, rows: u32) -> bool {
    values == rows as usize
}

/// A column with a null in every row has no value to match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nulls != rows))]
pub(super) fn has_values(nulls: u32, rows: u32) -> bool {
    nulls != rows
}

/// Whether a column holds false, given its least value. The least value of a column of nulls is only a default.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nulls < rows && !least))]
pub(super) fn holds_false(nulls: u32, rows: u32, least: bool) -> bool {
    nulls < rows && !least
}

/// One end of the interval, given whether its literal lies before the extremum or on it. An open end excludes its own literal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == End::Bounded(before || (on && closed)),
    excludes(out) <==> !before && !(on && closed),
))]
pub(super) fn end_of(before: bool, on: bool, closed: bool) -> End {
    End::Bounded(before || (on && closed))
}

/// Whether the interval can meet the extrema. An end that says nothing about the values excludes none of them, and neither
/// does the other end beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    lower is Alien || upper is Alien ==> out,
    !(lower is Alien) && !(upper is Alien) ==> (out <==> ordered && !excludes(lower) && !excludes(upper)),
))]
pub(super) fn meets(lower: End, upper: End, ordered: bool) -> bool {
    match (lower, upper) {
        (End::Alien, _) | (_, End::Alien) => true,
        (End::Free, End::Free) => ordered,
        (End::Bounded(low), End::Free) => ordered && low,
        (End::Free, End::Bounded(high)) => ordered && high,
        (End::Bounded(low), End::Bounded(high)) => ordered && low && high,
    }
}

/// Clearance is asked first, so that a block which is both uncleared and out of range counts once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Uncleared <==> !cleared,
    out is OutOfRange <==> cleared && !matches,
))]
pub(super) fn route(cleared: bool, matches: bool) -> Route {
    if !cleared {
        Route::Uncleared
    } else if !matches {
        Route::OutOfRange
    } else {
        Route::Scan
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_word_of_a_requirement_needs_its_own_clearance() {
        for word in 0..4 {
            let mut required = [0; 4];
            if let Some(bits) = required.get_mut(word) {
                *bits = 2;
            }
            assert!(covers(&required, &required));
            assert!(!covers(&required, &[1; 4]));
            assert!(covers(&[0; 4], &required));
        }
        assert_eq!(common_labels(&[3, 1, 0, 7], &[1, 2, 4, 7]), [1, 0, 0, 7]);
        assert_eq!(union_labels(&[3, 1, 0, 7], &[1, 2, 4, 7]), [3, 3, 4, 7]);
    }

    #[test]
    fn an_end_of_another_type_excludes_nothing() {
        let (inside, outside) = (End::Bounded(true), End::Bounded(false));
        assert!(meets(End::Alien, outside, false));
        assert!(meets(outside, End::Alien, false));
        assert!(meets(End::Free, End::Free, true));
        assert!(!meets(outside, End::Free, true));
        assert!(!meets(End::Free, outside, true));
        assert!(!meets(inside, outside, true));
        assert!(!meets(inside, inside, false));
        assert!(meets(inside, inside, true));
    }

    #[test]
    fn an_open_end_excludes_its_own_literal() {
        assert_eq!(end_of(false, true, true), End::Bounded(true));
        assert_eq!(end_of(false, true, false), End::Bounded(false));
        assert_eq!(end_of(true, false, false), End::Bounded(true));
        assert_eq!(end_of(false, false, true), End::Bounded(false));
    }
}
