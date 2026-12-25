use crate::matrix::{Cells, Predicate, Way, alike, apart_cells, beside_points, cell_by_cell, evaluate_matrix, held, may_be, note, place, point_cells, symbol, turned, turned_cells, turned_matrix, way};
use crate::regions::Rel;
use vstd::prelude::*;

verus! {

/// Disjoint is the negation of intersects.
fn disjoint_is_no_intersection(cells: Cells, left: i8, right: i8) {
    let meets = evaluate_matrix(cells, left, right, Predicate::Intersects);
    let apart = evaluate_matrix(cells, left, right, Predicate::Disjoint);
    assert(apart == !meets);
}

/// A shape that contains another covers it and meets it, and so for within. Shapes that touch, cross or overlap meet.
fn a_named_relation_meets(cells: Cells, left: i8, right: i8)
    requires left >= 0,
{
    let meets = evaluate_matrix(cells, left, right, Predicate::Intersects);
    let contains = evaluate_matrix(cells, left, right, Predicate::Contains);
    let covers = evaluate_matrix(cells, left, right, Predicate::Covers);
    let within = evaluate_matrix(cells, left, right, Predicate::Within);
    let covered = evaluate_matrix(cells, left, right, Predicate::CoveredBy);
    let touches = evaluate_matrix(cells, left, right, Predicate::Touches);
    let crosses = evaluate_matrix(cells, left, right, Predicate::Crosses);
    let overlaps = evaluate_matrix(cells, left, right, Predicate::Overlaps);
    proof { cell_by_cell(cells); }
    assert(contains ==> covers && meets);
    assert(within ==> covered && meets);
    assert(touches || crosses || overlaps ==> meets);
    assert(touches ==> !contains && !within && !crosses && !overlaps);
}

/// Shapes are equal exactly where each covers the other. A shape that covers one with a point meets it.
fn covers_both_ways_is_equal(cells: Cells, left: i8, right: i8)
    requires exists|i: int, j: int| 0 <= i < 3 && 0 <= j < 2 && #[trigger] held(cells, i, j),
{
    let meets = evaluate_matrix(cells, left, right, Predicate::Intersects);
    let covers = evaluate_matrix(cells, left, right, Predicate::Covers);
    let covered = evaluate_matrix(cells, left, right, Predicate::CoveredBy);
    let equals = evaluate_matrix(cells, left, right, Predicate::Equals);
    assert(equals == (covers && covered));
    proof {
        let (i, j) = choose|i: int, j: int| 0 <= i < 3 && 0 <= j < 2 && #[trigger] held(cells, i, j);
        assert(held(cells, i, j));
        if covers { assert(i < 2); }
    }
    assert(covers ==> meets);
}

/// The answer does not depend on the order of the shapes where the predicate names none.
fn a_symmetric_predicate_has_one_answer(cells: Cells, other: Cells, left: i8, right: i8)
    requires turned(cells, other),
{
    proof { turned_cells(cells, other); }
    assert(Predicate::Intersects.says(cells, left, right) == Predicate::Intersects.says(other, right, left));
    let (meets, turned_meets) = (evaluate_matrix(cells, left, right, Predicate::Intersects), evaluate_matrix(other, right, left, Predicate::Intersects));
    let (apart, turned_apart) = (evaluate_matrix(cells, left, right, Predicate::Disjoint), evaluate_matrix(other, right, left, Predicate::Disjoint));
    let (equals, turned_equals) = (evaluate_matrix(cells, left, right, Predicate::Equals), evaluate_matrix(other, right, left, Predicate::Equals));
    let (touches, turned_touches) = (evaluate_matrix(cells, left, right, Predicate::Touches), evaluate_matrix(other, right, left, Predicate::Touches));
    let (crosses, turned_crosses) = (evaluate_matrix(cells, left, right, Predicate::Crosses), evaluate_matrix(other, right, left, Predicate::Crosses));
    let (overlaps, turned_overlaps) = (evaluate_matrix(cells, left, right, Predicate::Overlaps), evaluate_matrix(other, right, left, Predicate::Overlaps));
    assert(meets == turned_meets && apart == turned_apart && equals == turned_equals);
    assert(touches == turned_touches && crosses == turned_crosses && overlaps == turned_overlaps);
}

/// Asking the transposed predicate of the shapes in the other order gives the same answer.
fn a_question_turns_with_its_shapes(cells: Cells, other: Cells, left: i8, right: i8, predicate: Predicate)
    requires turned(cells, other),
{
    let asked = evaluate_matrix(cells, left, right, predicate);
    let turned_question = predicate.transposed();
    let answered = evaluate_matrix(other, right, left, turned_question);
    assert(turned(cells, other));
    assert(predicate.says(cells, left, right) == turned_question.says(other, right, left));
    assert(asked == answered);
}

/// A matrix that is right only in the regions that the predicate reads gives the answer of the full matrix.
fn unread_regions_change_no_answer(seen: Cells, full: Cells, left: i8, right: i8, predicate: Predicate) {
    let read = predicate.reads(left, right);
    let from_seen = evaluate_matrix(seen, left, right, predicate);
    let from_full = evaluate_matrix(full, left, right, predicate);
    assert(alike(seen, full, read.0, read.1, read.2) ==> from_seen == from_full);
}

/// The answers for empty shapes keep the same laws.
fn empty_shapes_keep_the_laws(left_empty: bool, right_empty: bool) {
    let meets = Predicate::Intersects.apart(left_empty, right_empty);
    let apart = Predicate::Disjoint.apart(left_empty, right_empty);
    let contains = Predicate::Contains.apart(left_empty, right_empty);
    let covers = Predicate::Covers.apart(left_empty, right_empty);
    let covered = Predicate::CoveredBy.apart(left_empty, right_empty);
    assert(apart == !meets && !covers && !covered && !contains);
}

/// Two shapes that are not empty and have no common point: the short answer is that of their matrix.
fn the_short_answer_is_that_of_the_matrix(left: (i8, i8), right: (i8, i8), outside: i8, predicate: Predicate)
    requires left.0 >= 0, right.0 >= 0,
{
    let short = predicate.apart(false, false);
    let cells = apart_cells(left, right, outside);
    let long = evaluate_matrix(cells, left.0, right.0, predicate);
    assert(predicate.says(cells, left.0, right.0) == long);
    assert(short == long);
}

/// Sets of points are equal where neither has a point alone, and they meet where they have one in common.
fn point_sets_are_equal_where_neither_is_alone(common: bool, left_alone: bool, right_alone: bool) {
    let cells = point_cells(common, left_alone, right_alone);
    let equals = evaluate_matrix(cells, 0, 0, Predicate::Equals);
    let meets = evaluate_matrix(cells, 0, 0, Predicate::Intersects);
    assert(equals == (!left_alone && !right_alone));
    assert(meets == common);
}

/// A matrix that is turned twice is the first one.
fn two_turns_are_none(cells: &Cells) {
    let once = turned_matrix(cells);
    let twice = turned_matrix(&once);
    proof {
        assert forall|i: int, j: int| 0 <= i < 3 && 0 <= j < 3 implies #[trigger] twice@[i]@[j] == cells@[i]@[j] by {
            assert(twice@[i]@[j] == once@[j]@[i]);
            assert(once@[j]@[i] == cells@[i]@[j]);
        }
    }
}

/// The order in which two samples are noted changes nothing.
fn samples_have_no_order(cells: &Cells, i: Rel, j: Rel, first: i8, k: Rel, l: Rel, second: i8) {
    let mut one = *cells;
    note(&mut one, i, j, first);
    note(&mut one, k, l, second);
    let mut other = *cells;
    note(&mut other, k, l, second);
    note(&mut other, i, j, first);
    assert(forall|p: int, q: int| 0 <= p < 3 && 0 <= q < 3 ==> #[trigger] one@[p]@[q] == other@[p]@[q]);
}

/// Two cells with one symbol have one dimension.
fn a_symbol_names_one_dimension(a: i8, b: i8)
    requires -1 <= a <= 2, -1 <= b <= 2,
{
    let one = symbol(a);
    let other = symbol(b);
    assert((one == other) == (a == b));
}

/// For a set of points and another shape, where the points lie and that the shape has an inside give the answer of the full matrix.
/// `full` is that matrix: points have no boundary, and a finite set covers no line and no area.
fn where_points_lie_tells_all(full: Cells, dimension: i8, predicate: Predicate)
    requires
        dimension > 0, full@[2]@[0] == dimension,
        forall|j: int| 0 <= j < 3 ==> -1 <= #[trigger] full@[0]@[j] <= 0,
        forall|j: int| 0 <= j < 3 ==> !#[trigger] held(full, 1, j),
{
    let mut seen = beside_points(dimension, -1, -1);
    proof { cell_by_cell(seen); }
    if full[0][0] >= 0 { note(&mut seen, Rel::Inside, Rel::Inside, 0); }
    if full[0][1] >= 0 { note(&mut seen, Rel::Inside, Rel::Boundary, 0); }
    if full[0][2] >= 0 { note(&mut seen, Rel::Inside, Rel::Outside, 0); }
    proof {
        cell_by_cell(seen);
        cell_by_cell(full);
        assert(!held(full, 1, 0) && !held(full, 1, 1) && !held(full, 1, 2));
        assert(!held(seen, 1, 0) && !held(seen, 1, 1) && !held(seen, 1, 2));
        assert(seen@[0]@[0] == full@[0]@[0] && seen@[0]@[1] == full@[0]@[1] && seen@[0]@[2] == full@[0]@[2]);
        assert(seen@[2]@[0] == dimension);
    }
    let from_seen = evaluate_matrix(seen, 0, dimension, predicate);
    let from_full = evaluate_matrix(full, 0, dimension, predicate);
    assert(from_seen == from_full);
}

/// An answer that is given without a look at the shapes is that of the matrix they have.
fn a_known_answer_is_that_of_the_matrix(cells: Cells, near: bool, left: (i8, bool), right: (i8, bool), predicate: Predicate)
    requires left.0 >= 0, right.0 >= 0, may_be(cells, near),
{
    let looked = evaluate_matrix(cells, left.0, right.0, predicate);
    assert(predicate.says(cells, left.0, right.0) == looked);
    if let Way::Known(answer) = way(predicate, near, left, right) { assert(answer == looked); }
}

/// A point that a shape has in some part is not outside it, and areas take ends away: no end lies within one.
fn a_part_puts_its_points_in_the_shape(area: Rel, beside: bool, directions: usize, is_point: bool) {
    let out = place(area, beside, directions, is_point);
    assert(!(area is Outside) || directions > 0 || is_point ==> !(out is Outside));
    assert(area is Inside ==> out is Inside);
}

}
