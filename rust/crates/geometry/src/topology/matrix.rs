//! What the named predicates say of the intersection matrix of two shapes.
//!
//! A matrix has the interior, the boundary and the exterior of the left shape as its rows, and those of the right one as
//! its columns. Each cell is the dimension of the points that two of them have in common, or -1 where there is none.
//! `evaluate_matrix` answers from it. An evaluation fills only the cells that `Predicate::reads` names, and walks only
//! the edges that `walked` names; `way` says which evaluation is needed at all. `verification/verus/topology_matrix` mounts this file.

#![allow(unexpected_cfgs)]

use super::regions::Rel;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) type Cells = [[i8; 3]; 3];

/// Named topology operations share one intersection matrix.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Predicate {
    Intersects,
    Equals,
    Disjoint,
    Covers,
    CoveredBy,
    Contains,
    Within,
    Touches,
    Crosses,
    Overlaps,
}

/// What an answer needs, once it is known whether the shapes can meet.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Way {
    /// Nothing: this is the answer.
    Known(bool),
    /// Both shapes are points, and these are compared.
    Points,
    /// One shape is points, the left one or the right one. Each is located in the other shape.
    Located { left: bool },
    /// Edges are walked.
    Walked(Walk),
}

/// Whose edges are walked, and which of the two exteriors are read.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Walk {
    pub left: bool,
    pub right: bool,
    /// The left shape outside the right one.
    pub left_outside: bool,
    pub right_outside: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The row or the column of a part.
pub open spec fn place_of(part: Rel) -> int {
    match part { Rel::Inside => 0, Rel::Boundary => 1, Rel::Outside => 2 }
}

/// What the matrix can be: where the shapes are not near each other, neither has a point in the other.
pub open spec fn may_be(cells: Cells, near: bool) -> bool {
    near || (!meet(cells) && !left_within(cells) && !right_within(cells))
}

impl Walk {
    /// The regions that this walk fills answer the predicate, and every edge beside which they have points is walked.
    pub open spec fn suffices(self, predicate: Predicate, left: (i8, bool), right: (i8, bool), shared: bool) -> bool {
        &&& forall|seen: Cells, full: Cells| #[trigger] alike(seen, full, shared, self.left_outside, self.right_outside)
            ==> predicate.says(seen, left.0, right.0) == predicate.says(full, left.0, right.0)
        &&& shared ==> self.left && self.right
        &&& self.left_outside ==> self.left && (left.1 ==> self.right)
        &&& self.right_outside ==> self.right && (right.1 ==> self.left)
    }
}

/// Part `i` of the left shape and part `j` of the right one have a common point.
pub open spec fn held(cells: Cells, i: int, j: int) -> bool { cells@[i]@[j] >= 0 }

/// The shapes have a common point: interiors and boundaries belong to a shape.
pub open spec fn meet(cells: Cells) -> bool { exists|i: int, j: int| 0 <= i < 2 && 0 <= j < 2 && #[trigger] held(cells, i, j) }

/// No point of the left shape is outside the right one.
pub open spec fn left_within(cells: Cells) -> bool { forall|i: int| 0 <= i < 2 ==> !#[trigger] held(cells, i, 2) }

/// No point of the right shape is outside the left one.
pub open spec fn right_within(cells: Cells) -> bool { forall|j: int| 0 <= j < 2 ==> !#[trigger] held(cells, 2, j) }

/// The matrix of the same shapes in the other order.
pub open spec fn turned(cells: Cells, other: Cells) -> bool {
    forall|i: int, j: int| 0 <= i < 3 && 0 <= j < 3 ==> #[trigger] cells@[i]@[j] == other@[j]@[i]
}

/// `seen` tells what `full` tells of the common points, of the left shape outside the right one, and of the right one
/// outside the left. Outside, it may name a point of a boundary as one of the interior beside it.
pub open spec fn alike(seen: Cells, full: Cells, shared: bool, left_outside: bool, right_outside: bool) -> bool {
    &&& shared ==> seen@[0]@[0] == full@[0]@[0] && meet(seen) == meet(full)
    &&& left_outside ==> held(seen, 0, 2) == held(full, 0, 2) && left_within(seen) == left_within(full)
    &&& right_outside ==> held(seen, 2, 0) == held(full, 2, 0) && right_within(seen) == right_within(full)
}

impl Predicate {
    /// The meaning of a predicate for two shapes of these dimensions, neither empty.
    pub open spec fn says(self, cells: Cells, left: i8, right: i8) -> bool {
        match self {
            Predicate::Intersects => meet(cells),
            Predicate::Disjoint => !meet(cells),
            Predicate::Equals => left_within(cells) && right_within(cells),
            Predicate::Covers => right_within(cells),
            Predicate::CoveredBy => left_within(cells),
            Predicate::Contains => right_within(cells) && held(cells, 0, 0),
            Predicate::Within => left_within(cells) && held(cells, 0, 0),
            Predicate::Touches => meet(cells) && !held(cells, 0, 0),
            Predicate::Crosses => {
                if left < right {
                    held(cells, 0, 0) && held(cells, 0, 2)
                } else if left > right {
                    held(cells, 0, 0) && held(cells, 2, 0)
                } else {
                    left == 1 && cells@[0]@[0] == 0
                }
            },
            Predicate::Overlaps => left == right && cells@[0]@[0] == left && held(cells, 0, 2) && held(cells, 2, 0),
        }
    }
}

/// The three questions, cell by cell.
pub proof fn cell_by_cell(cells: Cells)
    ensures
        meet(cells) == (held(cells, 0, 0) || held(cells, 0, 1) || held(cells, 1, 0) || held(cells, 1, 1)),
        left_within(cells) == (!held(cells, 0, 2) && !held(cells, 1, 2)),
        right_within(cells) == (!held(cells, 2, 0) && !held(cells, 2, 1)),
{
    if meet(cells) {
        let (i, j) = choose|i: int, j: int| 0 <= i < 2 && 0 <= j < 2 && #[trigger] held(cells, i, j);
        assert((i == 0 || i == 1) && (j == 0 || j == 1));
    }
}

/// The three questions of the shapes in the other order.
pub proof fn turned_cells(cells: Cells, other: Cells)
    requires turned(cells, other),
    ensures
        cells@[0]@[0] == other@[0]@[0],
        held(cells, 0, 2) == held(other, 2, 0),
        held(cells, 2, 0) == held(other, 0, 2),
        meet(cells) == meet(other),
        left_within(cells) == right_within(other),
        right_within(cells) == left_within(other),
{
    cell_by_cell(cells);
    cell_by_cell(other);
    assert(cells@[0]@[0] == other@[0]@[0]);
    assert(cells@[0]@[1] == other@[1]@[0]);
    assert(cells@[1]@[0] == other@[0]@[1]);
    assert(cells@[1]@[1] == other@[1]@[1]);
    assert(cells@[0]@[2] == other@[2]@[0]);
    assert(cells@[1]@[2] == other@[2]@[1]);
    assert(cells@[2]@[0] == other@[0]@[2]);
    assert(cells@[2]@[1] == other@[1]@[2]);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Predicate {
    /// Which matrix regions the predicate reads: the operands' shared closures, the left closure outside the right, and
    /// the right outside the left. A matrix that is right in these gives the answer of the full one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|seen: Cells, full: Cells| #[trigger] alike(seen, full, out.0, out.1, out.2)
            ==> self.says(seen, left, right) == self.says(full, left, right),
    ))]
    pub(crate) fn reads(self, left: i8, right: i8) -> (bool, bool, bool) {
        match self {
            Self::Intersects | Self::Disjoint | Self::Touches => (true, false, false),
            Self::Equals => (false, true, true),
            Self::Covers => (false, false, true),
            Self::CoveredBy => (false, true, false),
            Self::Contains => (true, false, true),
            Self::Within => (true, true, false),
            Self::Crosses => (true, left < right, left > right),
            Self::Overlaps => (true, true, true),
        }
    }

    /// The predicate that says the same of the shapes in the other order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|cells: Cells, other: Cells, left: i8, right: i8| #[trigger] turned(cells, other)
            ==> #[trigger] self.says(cells, left, right) == out.says(other, right, left),
    ))]
    pub(crate) fn transposed(self) -> Self {
        let out = match self {
            Self::Contains => Self::Within,
            Self::Within => Self::Contains,
            Self::Covers => Self::CoveredBy,
            Self::CoveredBy => Self::Covers,
            Self::Intersects
            | Self::Equals
            | Self::Disjoint
            | Self::Touches
            | Self::Crosses
            | Self::Overlaps => self,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: Cells, other: Cells, left: i8, right: i8| #[trigger] turned(cells, other)
                implies #[trigger] self.says(cells, left, right) == out.says(other, right, left) by {
                turned_cells(cells, other);
            }
        }
        out
    }

    /// The answer for two shapes without a common point. Empty shapes equal each other, and an empty shape neither covers
    /// nor is covered. Every other answer is that of the matrix.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self is Disjoint || (self is Equals && left_empty && right_empty)),
        self is Disjoint ==> out,
        out ==> self is Disjoint || self is Equals,
        !(self is Covers || self is CoveredBy) ==> forall|cells: Cells, left: i8, right: i8|
            !meet(cells) && left_within(cells) == left_empty && right_within(cells) == right_empty && left >= 0
                ==> out == #[trigger] self.says(cells, left, right),
        !left_empty && !right_empty ==> forall|cells: Cells, left: i8, right: i8|
            !meet(cells) && !left_within(cells) && !right_within(cells) && left >= 0
                ==> out == #[trigger] self.says(cells, left, right),
    ))]
    pub(crate) fn apart(self, left_empty: bool, right_empty: bool) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|cells: Cells| !#[trigger] meet(cells) implies !held(cells, 0, 0) by { cell_by_cell(cells); }
        }
        match self {
            Self::Disjoint => true,
            Self::Equals => left_empty && right_empty,
            Self::Intersects
            | Self::Covers
            | Self::CoveredBy
            | Self::Contains
            | Self::Within
            | Self::Touches
            | Self::Crosses
            | Self::Overlaps => false,
        }
    }
}

/// Whose edges are walked for these regions, the left shape's and the right one's. A point of a shape outside the other one
/// is beside an edge of its own, or, where the other shape has an area, beside an edge of that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reads.0 ==> out.0 && out.1,
        reads.1 ==> out.0 && (left_area ==> out.1),
        reads.2 ==> out.1 && (right_area ==> out.0),
))]
pub(crate) fn walked(reads: (bool, bool, bool), left_area: bool, right_area: bool) -> (bool, bool) {
    let (shared, left_outside, right_outside) = reads;
    (
        shared || left_outside || (right_outside && right_area),
        shared || right_outside || (left_outside && left_area),
    )
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == predicate.says(cells, left_dimension, right_dimension)))]
pub(crate) fn evaluate_matrix(cells: Cells, left_dimension: i8, right_dimension: i8, predicate: Predicate) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { cell_by_cell(cells); }
    let within = cells[0][0];
    let met = within >= 0 || cells[0][1] >= 0 || cells[1][0] >= 0 || cells[1][1] >= 0;
    let left_outside = cells[0][2] >= 0 || cells[1][2] >= 0;
    let right_outside = cells[2][0] >= 0 || cells[2][1] >= 0;
    match predicate {
        Predicate::Intersects => met,
        Predicate::Disjoint => !met,
        Predicate::Equals => !left_outside && !right_outside,
        Predicate::Covers => !right_outside,
        Predicate::CoveredBy => !left_outside,
        Predicate::Contains => within >= 0 && !right_outside,
        Predicate::Within => within >= 0 && !left_outside,
        Predicate::Touches => within < 0 && met,
        Predicate::Crosses => {
            if left_dimension < right_dimension {
                within >= 0 && cells[0][2] >= 0
            } else if left_dimension > right_dimension {
                within >= 0 && cells[2][0] >= 0
            } else {
                left_dimension == 1 && within == 0
            }
        },
        Predicate::Overlaps => {
            left_dimension == right_dimension && within == left_dimension && cells[0][2] >= 0 && cells[2][0] >= 0
        },
    }
}

/// The matrix of two shapes without a common point, from the dimensions of the interior and the boundary of each and of what
/// lies outside both. An empty shape has neither interior nor boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !meet(out), out@[2]@[2] == outside,
        left_within(out) == (left.0 < 0 && left.1 < 0), right_within(out) == (right.0 < 0 && right.1 < 0),
        out@[0]@[2] == left.0, out@[1]@[2] == left.1, out@[2]@[0] == right.0, out@[2]@[1] == right.1,
))]
pub(crate) fn apart_cells(left: (i8, i8), right: (i8, i8), outside: i8) -> Cells {
    let out = [[-1, -1, left.0], [-1, -1, left.1], [right.0, right.1, outside]];
    #[cfg(verus_keep_ghost)]
    proof! { cell_by_cell(out); }
    out
}

/// The matrix of two sets of points: whether a point is in both, one in the left alone, and one in the right alone. Points
/// have no boundary, and never cover all there is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures meet(out) == common, held(out, 0, 0) == common, left_within(out) == !left_alone, right_within(out) == !right_alone,
))]
pub(crate) fn point_cells(common: bool, left_alone: bool, right_alone: bool) -> Cells {
    let within = if common { 0 } else { -1 };
    let left = if left_alone { 0 } else { -1 };
    let right = if right_alone { 0 } else { -1 };
    let out = [[within, -1, left], [-1, -1, -1], [right, -1, 2]];
    #[cfg(verus_keep_ghost)]
    proof! { cell_by_cell(out); }
    out
}

/// The matrix of the same shapes in the other order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures turned(out, *cells)))]
pub(crate) fn turned_matrix(cells: &Cells) -> Cells {
    let (a, b, c) = (cells[0], cells[1], cells[2]);
    [[a[0], b[0], c[0]], [a[1], b[1], c[1]], [a[2], b[2], c[2]]]
}

/// What an answer needs. `near` says whether the shapes can meet; each shape has its dimension, and whether it has an area.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left.0 >= 0, right.0 >= 0,
    ensures
        out matches Way::Known(answer) ==> forall|cells: Cells| may_be(cells, near) ==> answer == #[trigger] predicate.says(cells, left.0, right.0),
        !near ==> out is Known,
        out is Points ==> left.0 == 0 && right.0 == 0,
        out matches Way::Located { left: first } ==> (if first { left.0 == 0 && right.0 > 0 } else { left.0 > 0 && right.0 == 0 }),
        out matches Way::Walked(walk) ==> left.0 > 0 && right.0 > 0 && exists|shared: bool| #[trigger] walk.suffices(predicate, left, right, shared),
))]
pub(crate) fn way(predicate: Predicate, near: bool, left: (i8, bool), right: (i8, bool)) -> Way {
    if !near {
        return Way::Known(predicate.apart(false, false));
    }
    if left.0 == 0 || right.0 == 0 {
        return if left.0 == right.0 { Way::Points } else { Way::Located { left: left.0 == 0 } };
    }
    if matches!(predicate, Predicate::Overlaps) && left.0 != right.0 {
        return Way::Known(false);
    }
    let reads = predicate.reads(left.0, right.0);
    let walks = walked(reads, left.1, right.1);
    let walk = Walk { left: walks.0, right: walks.1, left_outside: reads.1, right_outside: reads.2 };
    let out = Way::Walked(walk);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(walk.suffices(predicate, left, right, reads.0));
        if let Way::Walked(w) = out {
            assert(w.suffices(predicate, left, right, reads.0));
        }
    }
    out
}

/// The matrix of a set of points and another shape before any point is located: what is outside every point has all of the
/// other shape's inside, since a finite set leaves something of it out. The boundary, and what lies outside both, are -1 where
/// nothing of them is left out, or where nobody asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@[2]@[0] == inside, out@[2]@[1] == boundary, out@[2]@[2] == outside,
        forall|i: int, j: int| 0 <= i < 2 && 0 <= j < 3 ==> !#[trigger] held(out, i, j) && out@[i]@[j] == -1,
))]
pub(crate) fn beside_points(inside: i8, boundary: i8, outside: i8) -> Cells {
    let out = [[-1, -1, -1], [-1, -1, -1], [inside, boundary, outside]];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < 2 && 0 <= j < 3 implies !#[trigger] held(out, i, j) by {
            assert((i == 0 || i == 1) && (j == 0 || j == 1 || j == 2));
        }
    }
    out
}

/// Notes that one part of the left shape and one of the right have points of this dimension in common. What was noted before
/// stands.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(cells)@[place_of(left)]@[place_of(right)]
            == (if old(cells)@[place_of(left)]@[place_of(right)] > dimension { old(cells)@[place_of(left)]@[place_of(right)] } else { dimension }),
        forall|p: int, q: int| 0 <= p < 3 && 0 <= q < 3 && (p != place_of(left) || q != place_of(right))
            ==> #[trigger] final(cells)@[p]@[q] == old(cells)@[p]@[q],
))]
pub(crate) fn note(cells: &mut Cells, left: Rel, right: Rel, dimension: i8) {
    let (i, j) = (row(left), row(right));
    let mut row = cells[i];
    if row[j] < dimension {
        row[j] = dimension;
    }
    cells[i] = row;
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place_of(part), out < 3))]
fn row(part: Rel) -> usize {
    match part {
        Rel::Inside => 0,
        Rel::Boundary => 1,
        Rel::Outside => 2,
    }
}

/// Notes that a part of one shape has points outside the other: of the left shape, or else of the right one.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires !(part is Outside),
    ensures
        left ==> !left_within(*final(cells)) && (held(*final(cells), 0, 2) <==> part is Inside || held(*old(cells), 0, 2)),
        !left ==> !right_within(*final(cells)) && (held(*final(cells), 2, 0) <==> part is Inside || held(*old(cells), 2, 0)),
        meet(*final(cells)) == meet(*old(cells)), final(cells)@[0]@[0] == old(cells)@[0]@[0],
))]
pub(crate) fn note_outside(cells: &mut Cells, left: bool, part: Rel) {
    #[cfg(verus_keep_ghost)]
    proof! { cell_by_cell(*cells); }
    if left {
        note(cells, part, Rel::Outside, 0);
    } else {
        note(cells, Rel::Outside, part, 0);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        cell_by_cell(*cells);
        assert(held(*cells, if left { place_of(part) } else { 2 }, if left { 2 } else { place_of(part) }));
        assert(cells@[0]@[0] == old(cells)@[0]@[0] && cells@[0]@[1] == old(cells)@[0]@[1]);
        assert(cells@[1]@[0] == old(cells)@[1]@[0] && cells@[1]@[1] == old(cells)@[1]@[1]);
    }
}

/// Where a point lies in a shape, from where it lies in the union of its areas (`beside`: a point on their boundary has points
/// outside them all beside it), from how many directions leave it along its lines, and from whether it is one of its points. It
/// is outside where no part has it. An end is a point that an odd number of directions leave along the lines, and is on the
/// boundary only where no area has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Outside) == (area is Outside && directions == 0 && !is_point),
        (out is Boundary) == (if area is Outside { directions % 2 == 1 } else { area is Boundary && beside }),
))]
pub(crate) fn place(area: Rel, beside: bool, directions: usize, is_point: bool) -> Rel {
    match area {
        Rel::Inside => Rel::Inside,
        Rel::Boundary => if beside { Rel::Boundary } else { Rel::Inside },
        Rel::Outside => {
            if directions % 2 == 1 {
                Rel::Boundary
            } else if directions > 0 || is_point {
                Rel::Inside
            } else {
                Rel::Outside
            }
        },
    }
}

/// The dimension of a boundary: that of areas is a line, unless they leave nothing out, and that of lines is their ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out < 0) == (if areas { all } else { !ends }), out >= 0 ==> out == (if areas { 1int } else { 0int }),
))]
pub(crate) fn boundary_of(areas: bool, all: bool, ends: bool) -> i8 {
    if areas {
        if all { -1 } else { 1 }
    } else if ends {
        0
    } else {
        -1
    }
}

/// The symbol of a cell of the matrix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out == 'F') == (cell < 0), (out == '0') == (cell == 0), (out == '1') == (cell == 1), (out == '2') == (cell > 1),
))]
pub(crate) fn symbol(cell: i8) -> char {
    if cell < 0 {
        'F'
    } else if cell == 0 {
        '0'
    } else if cell == 1 {
        '1'
    } else {
        '2'
    }
}
