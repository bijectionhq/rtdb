//! How a spatial value is posted, and how the box of a read meets a cell.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a geometry is indexed by.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Posting {
    /// One position.
    Point,
    /// An empty geometry, which meets nothing.
    Nothing,
    /// The cells of its cover.
    Cover,
}

/// What the payload of a posting holds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Payload {
    /// A longitude and a latitude.
    Point,
    /// The mark of a shape and its cover.
    Shape,
    /// Neither.
    Damaged,
}

/// How a box lies to a cell.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Touch {
    /// The whole cell is in the box.
    Inside,
    /// They can share a position.
    Meets,
    /// They share none.
    Misses,
}

/// Whether a position is posted: both of its coordinates are numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> longitude && latitude,
))]
pub(super) fn is_posted(longitude: bool, latitude: bool) -> bool {
    longitude && latitude
}

/// What a geometry is indexed by. A point is never empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Point <==> point,
        out is Nothing <==> !point && empty,
        out is Cover <==> !point && !empty,
))]
pub(super) fn posting_of(point: bool, empty: bool) -> Posting {
    if point {
        Posting::Point
    } else if empty {
        Posting::Nothing
    } else {
        Posting::Cover
    }
}

/// Preserve every face in leaf order when no bounded cover is available.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= faces@,
))]
pub(super) fn all_faces<T: Copy>(faces: [T; 6]) -> Vec<T> {
    let mut cover = Vec::with_capacity(6);
    cover.push(faces[0]);
    cover.push(faces[1]);
    cover.push(faces[2]);
    cover.push(faces[3]);
    cover.push(faces[4]);
    cover.push(faces[5]);
    cover
}

/// Whether a computed cover stands. `cells` is none where the work passed its bound. A cover without a cell would hide the shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (cells matches Some(count) && count > 0),
))]
pub(super) fn keeps_cover(cells: Option<usize>) -> bool {
    match cells {
        Some(count) => count > 0,
        None => false,
    }
}

/// The bytes of the payload of a shape: eight for its mark and eight for each cell. None can be counted past what memory can address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        8 * cells + 8 <= usize::MAX ==> out == 8 * cells + 8,
        8 * cells + 8 > usize::MAX ==> out == 0,
))]
pub(super) fn payload_room(cells: usize) -> usize {
    if cells <= (usize::MAX - 8) / 8 { cells * 8 + 8 } else { 0 }
}

/// What a payload of so many words holds. `marked` says that the first is the mark of a shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Point <==> words == 2 && !marked,
        out is Shape <==> words >= 2 && marked,
        out is Damaged <==> words < 2 || (words > 2 && !marked),
))]
pub(super) fn payload_of(words: usize, marked: bool) -> Payload {
    if words >= 2 && marked {
        Payload::Shape
    } else if words == 2 {
        Payload::Point
    } else {
        Payload::Damaged
    }
}

/// The leaf behind the last one of a range, where a read of the range ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        last < u64::MAX ==> out == last + 1,
        last == u64::MAX ==> out == last,
))]
pub(super) fn end_behind(last: u64) -> u64 {
    if last < u64::MAX { last + 1 } else { last }
}

/// Where a range begins that starts at the first leaf of the face. `face` is none where the leaf is no cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        face matches Some(first) ==> out == first,
        face is None ==> out == leaf,
))]
pub(super) fn face_start(face: Option<u64>, leaf: u64) -> u64 {
    match face {
        Some(first) => first,
        None => leaf,
    }
}

/// Extend only the lower bound to the start of the face.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        face matches Some(start) ==> out.0 == start,
        face is None ==> out.0 == first,
        out.1 == last,
))]
pub(super) fn face_bounds(face: Option<u64>, first: u64, last: u64) -> (u64, u64) {
    (face_start(face, first), last)
}

/// Whether one box holds another, by its four sides.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> west && south && east && north,
))]
pub(super) fn holds_sides(west: bool, south: bool, east: bool, north: bool) -> bool {
    west && south && east && north
}

/// How the boxes of a query lie to one piece of a cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Inside <==> inside,
        out is Meets <==> !inside && meets,
        out is Misses <==> !inside && !meets,
))]
pub(super) fn touch_of(inside: bool, meets: bool) -> Touch {
    if inside {
        Touch::Inside
    } else if meets {
        Touch::Meets
    } else {
        Touch::Misses
    }
}

/// How they lie to a cell of two pieces. Only pieces that agree can place it inside or outside.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Inside <==> first is Inside && second is Inside,
        out is Misses <==> first is Misses && second is Misses,
        out is Meets <==> !(first is Inside && second is Inside) && !(first is Misses && second is Misses),
))]
pub(super) fn touch_across(first: Touch, second: Touch) -> Touch {
    match (first, second) {
        (Touch::Inside, Touch::Inside) => Touch::Inside,
        (Touch::Misses, Touch::Misses) => Touch::Misses,
        _ => Touch::Meets,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer {
        Ok(cells) => if require_cells && cells@.len() == 0 { None } else { Some(cells) },
        Err(_) => None,
    },
))]
pub(super) fn usable_cover<T, E>(answer: Result<Vec<T>, E>, require_cells: bool) -> Option<Vec<T>> {
    match answer {
        Ok(cells) => {
            if require_cells && !keeps_cover(Some(cells.len())) { None } else { Some(cells) }
        }
        Err(_) => None,
    }
}
