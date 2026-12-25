//! What the named predicates say of the intersection matrix of two shapes.
//!
//! A matrix has the interior, the boundary and the exterior of the left shape as its rows, and those of the right one as
//! its columns. Each cell is the dimension of the points that two of them have in common, or -1 where there is none.
//! `evaluate_matrix` answers from it. An evaluation fills only the cells that `Predicate::reads` names, and walks only
//! the edges that `walked` names. `verification/verus/topology_matrix` mounts this file.

#![allow(unexpected_cfgs)]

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

#[cfg(verus_keep_ghost)]
verus! {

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

/// Notes that part `i` of the left shape and part `j` of the right one have points of this dimension in common. What was
/// noted before stands.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires i < 3, j < 3,
    ensures
        final(cells)@[i as int]@[j as int] == (if old(cells)@[i as int]@[j as int] > dimension { old(cells)@[i as int]@[j as int] } else { dimension }),
        forall|p: int, q: int| 0 <= p < 3 && 0 <= q < 3 && (p != i || q != j) ==> #[trigger] final(cells)@[p]@[q] == old(cells)@[p]@[q],
))]
pub(crate) fn note(cells: &mut Cells, i: usize, j: usize, dimension: i8) {
    let mut row = cells[i];
    if row[j] < dimension {
        row[j] = dimension;
    }
    cells[i] = row;
}

/// Where a point lies in linework that leaves it in this many directions: an end is a point that an odd number leave.
/// Interior 0, boundary 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out < 2, (out == 1) == (directions % 2 == 1)))]
pub(crate) fn line_place(directions: usize) -> usize { directions % 2 }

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
