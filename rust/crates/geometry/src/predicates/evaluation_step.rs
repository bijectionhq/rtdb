//! Spatial operand admission, unknown results and metric availability.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Subject { Absent, Geometry, Position(bool), Region }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn allowed(unknown: bool, distance: bool, ground: bool) -> bool {
    ground || unknown || distance
}

pub(crate) open spec fn unknown_result(subject: Subject) -> Option<bool> {
    match subject {
        Subject::Geometry => Some(false),
        Subject::Absent => Some(true),
        Subject::Position(accurate) => Some(!accurate),
        Subject::Region => None,
    }
}

pub(crate) open spec fn absent(left: bool, right: bool) -> bool { left || right }

pub(crate) open spec fn measurable(left: bool, right: bool) -> bool { !left && !right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == expected),
))]
pub(crate) fn arity(actual: usize, expected: usize) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (allowed(unknown, distance, ground)),
))]
pub(crate) fn allowed_space(unknown: bool, distance: bool, ground: bool) -> bool {
    unknown || distance || ground
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (equal != Some(false)),
))]
pub(crate) fn space_matches(equal: Option<bool>) -> bool {
    match equal {
        None => true,
        Some(same) => same,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unknown_result(subject),
))]
pub(crate) fn unknown(subject: Subject) -> Option<bool> {
    match subject {
        Subject::Absent => Some(true),
        Subject::Geometry => Some(false),
        Subject::Position(accurate) => Some(!accurate),
        Subject::Region => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (absent(left, right)),
))]
pub(crate) fn missing(left: bool, right: bool) -> bool {
    left || right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (measurable(empty_left, empty_right)),
))]
pub(crate) fn distance_defined(empty_left: bool, empty_right: bool) -> bool {
    !empty_left && !empty_right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fields == Some(4) && west && east && south && north && ordered),
))]
pub(crate) fn box_shape(fields: Option<usize>, west: bool, east: bool, south: bool, north: bool, ordered: bool) -> bool {
    match fields {
        Some(4) => west && east && south && north && ordered,
        Some(_) | None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fields == Some(2)),
))]
pub(crate) fn circle_shape(fields: Option<usize>) -> bool {
    matches!(fields, Some(2))
}
