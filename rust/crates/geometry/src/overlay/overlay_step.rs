//! What an overlay keeps of two operands: which sides of a piece and which points, how its rings join, and when no value
//! writes the result.
//!
//! `verification/verus/w18_c04_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Set operations evaluated on both sides of each cut edge.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Overlay {
    Intersection,
    Union,
    SymmetricDifference,
    Difference,
}

/// What a piece of an operand's edge is in the result.
#[derive(Clone, Copy)]
pub(super) enum PieceUse {
    Dropped,
    /// It is a line, with the interior on neither side.
    Line,
    /// It bounds an area on its left.
    Along,
    /// It bounds an area on its right.
    Against,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the result holds what the first operand holds or not, and the second one holds or not.
pub(super) open spec fn result_holds(operation: Overlay, first: bool, second: bool) -> bool {
    match operation {
        Overlay::Intersection => first && second,
        Overlay::Union => first || second,
        Overlay::SymmetricDifference => first != second,
        Overlay::Difference => first && !second,
    }
}

/// Whether ring `k` lies on one side of both rings, or is one of them.
pub(super) open spec fn unparted(holds: Seq<Vec<bool>>, i: int, j: int, k: int) -> bool {
    k == i || k == j || holds[k]@[i] == holds[k]@[j]
}

}

/// Whether the result holds a side or a point, by whether each operand does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> result_holds(operation, first, second)))]
pub(super) fn holds(operation: Overlay, first: bool, second: bool) -> bool {
    match operation {
        Overlay::Intersection => first && second,
        Overlay::Union => first || second,
        Overlay::SymmetricDifference => first != second,
        Overlay::Difference => first && !second,
    }
}

/// Whether a point member can be a point of the result. A difference has none of what it takes away.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> operation is Difference && !of_first))]
pub(super) fn may_stay(operation: Overlay, of_first: bool) -> bool {
    match operation {
        Overlay::Intersection | Overlay::Union | Overlay::SymmetricDifference => true,
        Overlay::Difference => of_first,
    }
}

/// Whether a cut can be a point of the result. Two boundaries that only touch have one in common.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> operation is Intersection))]
pub(super) fn may_touch(operation: Overlay) -> bool {
    match operation {
        Overlay::Intersection => true,
        Overlay::Union | Overlay::SymmetricDifference => false,
        Overlay::Difference => false,
    }
}

/// What a piece is in the result, by whether the result holds its left side, its right side and the piece itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Dropped <==> (left && right) || (!left && !right && !held),
        out is Line <==> !left && !right && held,
        out is Along <==> left && !right,
        out is Against <==> right && !left,
))]
pub(super) fn piece_use(left: bool, right: bool, held: bool) -> PieceUse {
    if left && right {
        PieceUse::Dropped
    } else if left {
        PieceUse::Along
    } else if right {
        PieceUse::Against
    } else if held {
        PieceUse::Line
    } else {
        PieceUse::Dropped
    }
}

/// Whether the edge `other` of operand `y` comes before the edge `id` of operand `x`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> x < y || (x == y && id <= other)))]
pub(super) fn comes_before(y: usize, other: usize, x: usize, id: usize) -> bool {
    y < x || (y == x && other < id)
}

/// Whether the result has an area that none of its polygons bounds. A plane has no such area.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> geographic && covered && polygons == 0))]
pub(super) fn has_no_bound(geographic: bool, covered: bool, polygons: usize) -> bool {
    geographic && covered && polygons == 0
}

/// Whether nothing is left of a result that is not empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> collapsed && polygons + lines + points == 0))]
pub(super) fn is_lost(collapsed: bool, polygons: usize, lines: usize, points: usize) -> bool {
    collapsed && polygons == 0 && lines == 0 && points == 0
}

/// Whether a point of the result could lie on another part of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> points == 0 || polygons + lines == 0))]
pub(super) fn may_be_covered(points: usize, polygons: usize, lines: usize) -> bool {
    points != 0 && (polygons != 0 || lines != 0)
}

/// Whether a closed list of positions bounds something: it has three of them, and the first one again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> positions < 4))]
pub(super) fn is_ring(positions: usize) -> bool { positions >= 4 }

/// Whether a ring keeps the vertex between two of its pieces. One within an operand's edge is dropped, but never the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !last && one_edge))]
pub(super) fn keeps_vertex(last: bool, one_edge: bool) -> bool { last || !one_edge }

/// Whether the search for the start of a ring goes on to the piece before: that one lies on the same edge, and is not the
/// piece where the search began.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_edge && !around))]
pub(super) fn goes_back(around: bool, one_edge: bool) -> bool { one_edge && !around }

/// The vertex after `at` in a ring of `count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < count,
    ensures out < count, at + 1 < count ==> out == at + 1, at + 1 == count ==> out == 0,
))]
pub(super) fn vertex_after(at: usize, count: usize) -> usize {
    if at < count - 1 { at + 1 } else { 0 }
}

/// Whether rings `i` and `j` bound one component: each lies on the other's interior side, and no other ring parts them.
/// `holds[i][j]` says that ring `j` lies on the interior side of ring `i`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        i < holds@.len(), j < holds@.len(),
        forall|k: int| 0 <= k < holds@.len() ==> (#[trigger] holds@[k])@.len() == holds@.len(),
    ensures out <==> holds@[i as int]@[j as int] && holds@[j as int]@[i as int]
        && (forall|k: int| 0 <= k < holds@.len() ==> #[trigger] unparted(holds@, i as int, j as int, k)),
))]
pub(super) fn bound_together(holds: &[Vec<bool>], i: usize, j: usize) -> bool {
    let (one, other) = (&holds[i], &holds[j]);
    if !one[j] || !other[i] {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= holds@.len(), i < holds@.len(), j < holds@.len(),
            holds@[i as int]@[j as int], holds@[j as int]@[i as int],
            forall|k: int| 0 <= k < holds@.len() ==> (#[trigger] holds@[k])@.len() == holds@.len(),
            forall|k: int| 0 <= k < next ==> #[trigger] unparted(holds@, i as int, j as int, k),
        decreases holds@.len() - next,
    ))]
    while next < holds.len() {
        let row = &holds[next];
        if next != i && next != j && row[i] != row[j] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!unparted(holds@, i as int, j as int, next as int)); }
            return false;
        }
        next += 1;
    }
    true
}
