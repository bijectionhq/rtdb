//! What a WKB header means, which body follows it, and how many bytes each part takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What follows the header of a geometry.
#[derive(Clone, Copy)]
pub(super) enum Body {
    /// One position without a count.
    Position,
    /// A count and that many positions.
    Run,
    /// A count and that many runs, none with a header.
    Rings,
    /// A count and that many geometries, each with its own header.
    Members,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The coordinates of one position.
pub open spec fn axes(z: bool) -> int { if z { 3 } else { 2 } }

/// The bytes of one position.
pub open spec fn stride(z: bool) -> int { 8 * axes(z) }

/// The bytes of so many positions.
pub open spec fn run(count: int, z: bool) -> int { if z { count * 24 } else { count * 16 } }

/// What a header adds to the code of a kind that has heights.
pub open spec fn height_mark(z: bool) -> int { if z { 1_000 } else { 0 } }

/// The depth of a member of a geometry at `depth`.
pub open spec fn member_depth(depth: int, collection: bool) -> int { if collection { depth + 1 } else { depth } }

}

/// How many coordinates a position has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == axes(z),
))]
pub(super) fn dimensions(z: bool) -> usize {
    if z { 3 } else { 2 }
}

/// How many bytes a position takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stride(z),
))]
pub(super) fn position_bytes(z: bool) -> usize {
    if z { 24 } else { 16 }
}

/// The type word that a header writes for the kind `code`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= code <= 7,
    ensures out == code + height_mark(z),
))]
pub(super) fn wire_code(code: i64, z: bool) -> u32 {
    if z { code as u32 + 1_000 } else { code as u32 }
}

/// The kind code that a type word stands for. A word without the declared heights gives the code of no kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == word - height_mark(z),
))]
pub(super) fn kind_code(word: u32, z: bool) -> i64 {
    if z { word as i64 - 1_000 } else { word as i64 }
}

/// Whether the first byte of a header names a byte order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (order == 0 || order == 1),
))]
pub(super) fn names_order(order: u8) -> bool {
    order <= 1
}

/// Whether a member of the kind `code` may stand where `expected` is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected is None || expected == Some(code)),
))]
pub(super) fn admits_kind(expected: Option<i64>, code: i64) -> bool {
    match expected {
        None => true,
        Some(kind) => kind == code,
    }
}

/// What follows a header of the kind `code`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Position <==> code == 1,
        out is Run <==> code == 2,
        out is Rings <==> code == 3,
))]
pub(super) fn body_of(code: i64) -> Body {
    if code == 1 {
        Body::Position
    } else if code == 2 {
        Body::Run
    } else if code == 3 {
        Body::Rings
    } else {
        Body::Members
    }
}

/// The kind of the parts of `code` that have no header of their own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        code == 2 ==> out == Some(1i64),
        code == 3 ==> out == Some(2i64),
        out is None <==> (code != 2 && code != 3),
))]
pub(super) fn bare_part(code: i64) -> Option<i64> {
    if code == 2 {
        Some(1)
    } else if code == 3 {
        Some(2)
    } else {
        None
    }
}

/// Whether a count stays within what a tier admits in one array.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count <= limit,
))]
pub(super) fn count_fits(count: usize, limit: usize) -> bool {
    count <= limit
}

/// The bytes of `count` positions. A run longer than any input asks for more bytes than there can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        run(count as int, z) <= usize::MAX ==> out == run(count as int, z),
        run(count as int, z) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn run_bytes(count: usize, z: bool) -> usize {
    if z {
        if count <= usize::MAX / 24 { count * 24 } else { usize::MAX }
    } else {
        if count <= usize::MAX / 16 { count * 16 } else { usize::MAX }
    }
}

/// The depth of a member, or `None` where collections nest deeper than 16.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> member_depth(depth as int, collection) > 16,
        out matches Some(next) ==> next == member_depth(depth as int, collection),
))]
pub(super) fn descend(depth: usize, collection: bool) -> Option<usize> {
    if collection {
        if depth < 16 { Some(depth + 1) } else { None }
    } else if depth <= 16 {
        Some(depth)
    } else {
        None
    }
}

/// How many coordinates a position shows. An empty point is written as a position of NaNs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        empty ==> out == 0,
        !empty ==> out == axes(z),
))]
pub(super) fn shown_axes(empty: bool, z: bool) -> usize {
    if empty { 0 } else { dimensions(z) }
}

/// The bytes after the header of an empty geometry: NaNs for a point, and a count of zero for any other kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        point ==> out == stride(z),
        !point ==> out == 4,
))]
pub(super) fn empty_bytes(point: bool, z: bool) -> usize {
    if point { position_bytes(z) } else { 4 }
}

/// The bytes of a count and `count` positions, each behind a header of its own where they are `members`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 4 + count * 29 <= usize::MAX,
    ensures out == 4 + run(count as int, z) + (if members { count * 5 } else { 0int }),
))]
pub(super) fn listed_bytes(count: usize, members: bool, z: bool) -> usize {
    if members {
        if z { 4 + count * 29 } else { 4 + count * 21 }
    } else {
        if z { 4 + count * 24 } else { 4 + count * 16 }
    }
}

/// The bytes in front of a part: a byte order and a type word where it is one of the `members`, and nothing where it is bare.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        members ==> out == 5,
        !members ==> out == 0,
))]
pub(super) fn header_bytes(members: bool) -> usize {
    if members { 5 } else { 0 }
}

/// Whether an input is longer than any that its tier admits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > limit,
))]
pub(super) fn too_long(bytes: usize, limit: usize) -> bool {
    bytes > limit
}
