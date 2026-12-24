use crate::matrix::{Cells, Predicate, alike, cell_by_cell, evaluate_matrix, held, turned, turned_cells};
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

}
