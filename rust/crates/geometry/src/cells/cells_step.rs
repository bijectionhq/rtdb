//! How the axes of a direction lie on the six cube faces, and how the corners of a cell follow each other.
//!
//! S2 numbers the faces: 0 to 2 look along x, y and z, and 3 to 5 against them. The two coordinates (u, v) of a face run
//! along its other two axes, with a sign of their own. This file names axes and signs only, so it computes no direction.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a component of a direction is on a face.
#[derive(Clone, Copy)]
pub(super) enum Part {
    /// The axis of the face.
    Depth,
    U,
    V,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The axis of a face.
pub open spec fn depth_axis(face: u8) -> int { if face < 3 { face as int } else if face < 5 { face - 3 } else { 2 } }

/// A face looks against its axis.
pub open spec fn looks_back(face: u8) -> bool { face >= 3 }

/// The first axis that is not `axis`, and the last.
pub open spec fn lower(axis: int) -> int { if axis == 0 { 1 } else { 0 } }

pub open spec fn upper(axis: int) -> int { if axis == 2 { 1 } else { 2 } }

/// The axis that u runs along, and the one of v. They change places on the faces that look back.
pub open spec fn u_axis(face: u8) -> int { if looks_back(face) { upper(depth_axis(face)) } else { lower(depth_axis(face)) } }

pub open spec fn v_axis(face: u8) -> int { if looks_back(face) { lower(depth_axis(face)) } else { upper(depth_axis(face)) } }

/// The coordinate along `axis` is the component there over that of the face's axis, with its sign turned.
pub open spec fn turned(face: u8, axis: int) -> bool {
    if axis == lower(depth_axis(face)) { depth_axis(face) > 0 } else { depth_axis(face) == 2 }
}

/// The corner that comes after another, and the sides that a corner lies on.
pub open spec fn corner_after(corner: int) -> int { if corner < 3 { corner + 1 } else { 0 } }

pub open spec fn far_in_u(corner: int) -> bool { corner == 1 || corner == 2 }

pub open spec fn far_in_v(corner: int) -> bool { corner == 2 || corner == 3 }

/// The bytes that a cover asks for: three ids for each cell that it may keep, and fourteen more.
pub open spec fn asked(cells: int) -> int { 24 * cells + 112 }

}

/// The corner after `corner`, counterclockwise. The first follows the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 4, out == corner_after(corner as int),
))]
pub(super) fn next_corner(corner: usize) -> usize {
    if corner < 3 { corner + 1 } else { 0 }
}

/// The axis of a face, and whether the face looks against it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 < 3, out.0 == depth_axis(face), out.1 == looks_back(face),
))]
pub(super) fn face_axis(face: u8) -> (usize, bool) {
    match face {
        0 => (0, false),
        1 => (1, false),
        2 => (2, false),
        3 => (0, true),
        4 => (1, true),
        _ => (2, true),
    }
}

/// The axes that u and v of a face run along, each with whether its sign is turned.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0.0 < 3, out.0.0 == u_axis(face), out.0.1 == turned(face, u_axis(face)),
        out.1.0 < 3, out.1.0 == v_axis(face), out.1.1 == turned(face, v_axis(face)),
))]
pub(super) fn face_sides(face: u8) -> ((usize, bool), (usize, bool)) {
    match face {
        0 => ((1, false), (2, false)),
        1 => ((0, true), (2, false)),
        2 => ((0, true), (1, true)),
        3 => ((2, false), (1, false)),
        4 => ((2, false), (0, true)),
        _ => ((1, true), (0, true)),
    }
}

/// What the component along `axis` is in the direction of (u, v) on a face, and whether its sign is turned.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 is Depth <==> axis == depth_axis(face),
        out.0 is U <==> axis == u_axis(face),
        out.0 is Depth ==> out.1 == looks_back(face),
        out.0 is U ==> out.1 == (turned(face, u_axis(face)) != looks_back(face)),
        out.0 is V ==> out.1 == (turned(face, v_axis(face)) != looks_back(face)),
))]
pub(super) fn part_along(face: u8, axis: usize) -> (Part, bool) {
    let (depth, back) = face_axis(face);
    let (u, v) = face_sides(face);
    if axis == depth {
        (Part::Depth, back)
    } else if axis == u.0 {
        (Part::U, u.1 != back)
    } else {
        (Part::V, v.1 != back)
    }
}

/// Whether a corner lies on the far side of its cell in u, and in v.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <==> far_in_u(corner as int), out.1 <==> far_in_v(corner as int),
))]
pub(super) fn corner_sides(corner: usize) -> (bool, bool) {
    match corner {
        1 => (true, false),
        2 => (true, true),
        3 => (false, true),
        _ => (false, false),
    }
}

/// Whether a cover may keep as many cells as there are faces, which is where it begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> cells <= 5))]
pub(super) fn holds_every_face(cells: usize) -> bool {
    cells >= 6
}

/// The bytes that a cover of so many cells asks for, or the largest `usize` where that lies above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures asked(cells as int) <= usize::MAX ==> out == asked(cells as int), asked(cells as int) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn cover_bytes(cells: usize) -> usize {
    if cells <= (usize::MAX - 112) / 24 { cells * 24 + 112 } else { usize::MAX }
}

/// Whether two arcs share a point. Zero says that they touch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> sign < 0))]
pub(super) fn arcs_meet(sign: i8) -> bool {
    sign >= 0
}
