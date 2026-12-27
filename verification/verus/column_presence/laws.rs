// The type of a stored column follows from its own cells.

use crate::column_presence::{Presence, a_count_tells_the_cells, counted, nulls_in, presence, told_by, visible_presence};
use crate::column_presence::{field_action, mask_evidence, preserves_metadata, review_leg};
use vstd::prelude::*;

verus! {

/// A normalization pass may change the execution layout but may never discard unsupported metadata.
fn dense_leg_obligations(roundtrip: Option<bool>, compatible_children: bool, normalize: bool) {
    proof {
        match roundtrip {
            None | Some(true) | Some(false) => {}
        }
    }
    let metadata = preserves_metadata(roundtrip);
    let review = review_leg(metadata && compatible_children, normalize);
    assert((review is Refuse) <==> roundtrip == Some(false) || !compatible_children);
    assert((review is CheckExecution) <==> !normalize && compatible_children && roundtrip != Some(false));
    assert(review is Normalize ==> normalize && metadata);
}

/// Decoding the old union's legs is necessary exactly in the absence of other null evidence.
fn collapsed_union_needs_its_legs(changed: bool, null: bool, union: bool, declared: bool, masked: bool) {
    let action = field_action(changed, null, union, declared);
    let evidence = mask_evidence(masked, true);
    assert((action is Inspect && evidence is None) <==>
        changed && !null && !union && !declared && !masked);
}

/// A null replacement always clears the old metadata, even on a previously nullable field.
fn null_replacement_forgets_extensions(declared: bool) {
    let action = field_action(true, true, false, declared);
    assert(action is NewNull);
}

/// Which of the cells are null.
pub open spec fn marks<T>(cells: Seq<Option<T>>) -> Seq<bool> {
    Seq::new(cells.len(), |at: int| cells[at] is None)
}

/// Each cell of one column is a cell of the other, wherever it stands and however often.
pub open spec fn same_cells<T>(a: Seq<Option<T>>, b: Seq<Option<T>>) -> bool {
    &&& forall|at: int| 0 <= at < a.len() ==> b.contains(#[trigger] a[at])
    &&& forall|at: int| 0 <= at < b.len() ==> a.contains(#[trigger] b[at])
}

proof fn marks_go_along<T>(a: Seq<Option<T>>, b: Seq<Option<T>>, mark: bool)
    requires same_cells(a, b), marks(a).contains(mark),
    ensures marks(b).contains(mark),
{
    let at = choose|at: int| 0 <= at < marks(a).len() && marks(a)[at] == mark;
    assert(b.contains(a[at]));
    let other = choose|other: int| 0 <= other < b.len() && b[other] == a[at];
    assert(marks(b)[other] == mark);
}

/// COLUMN-PRESENCE-1. Two columns that hold the same cells are typed alike, in whichever order the cells stand and whatever
/// stands beside the columns.
fn the_same_cells_have_one_type<T>(
    rows: usize, nulls: usize, other_rows: usize, other_nulls: usize, a: Ghost<Seq<Option<T>>>, b: Ghost<Seq<Option<T>>>,
) -> (out: (Presence, Presence))
    requires
        same_cells(a@, b@),
        counted(marks(a@), rows, nulls),
        counted(marks(b@), other_rows, other_nulls),
    ensures out.0 == out.1, out.0 == told_by(marks(a@)),
{
    let out = (presence(rows, nulls), presence(other_rows, other_nulls));
    proof {
        assert forall|mark: bool| #[trigger] marks(a@).contains(mark) == marks(b@).contains(mark) by {
            if marks(a@).contains(mark) { marks_go_along(a@, b@, mark); }
            if marks(b@).contains(mark) { marks_go_along(b@, a@, mark); }
        }
        if a@.len() > 0 { assert(b@.contains(a@[0])); }
        if b@.len() > 0 { assert(a@.contains(b@[0])); }
    }
    out
}

/// COLUMN-PRESENCE-2. A column takes a null exactly where it holds one, and has a type of its own exactly where it holds a
/// value. So no cell is stored in a column that cannot hold it.
fn a_column_holds_its_cells<T>(rows: usize, nulls: usize, cells: Ghost<Seq<Option<T>>>) -> (out: Presence)
    requires counted(marks(cells@), rows, nulls),
    ensures
        (out is Null || out is Nullable) <==> exists|at: int| 0 <= at < cells@.len() && (#[trigger] cells@[at]) is None,
        (out is Filled || out is Nullable) <==> exists|at: int| 0 <= at < cells@.len() && (#[trigger] cells@[at]) is Some,
{
    let out = presence(rows, nulls);
    proof {
        let told = marks(cells@);
        assert forall|at: int| 0 <= at < cells@.len() implies told.contains((#[trigger] cells@[at]) is None) by {
            assert(told[at] == (cells@[at] is None));
        }
        if told.contains(true) {
            let at = choose|at: int| 0 <= at < told.len() && told[at];
            assert(cells@[at] is None);
        }
        if told.contains(false) {
            let at = choose|at: int| 0 <= at < told.len() && !told[at];
            assert(cells@[at] is Some);
        }
        if cells@.len() > 0 { assert(told.contains(cells@[0] is None)); }
    }
    out
}

/// Counting an arbitrary number of hidden slots in both totals preserves the type of the visible cells.
fn hidden_slots_do_not_type_a_child<T>(
    rows: usize, combined: usize, hidden: usize, cells: Ghost<Seq<Option<T>>>,
) -> (out: Presence)
    requires
        rows == hidden + cells@.len(),
        combined == hidden + nulls_in(marks(cells@)),
    ensures out == told_by(marks(cells@)),
{
    proof { a_count_tells_the_cells(marks(cells@)); }
    visible_presence(rows, combined, hidden)
}

/// A page of the two cells null and seven is typed by them.
proof fn there_is_a_column_of_each_kind()
    ensures
        told_by(marks(seq![None::<int>, Some(7)])) == Presence::Nullable,
        counted(marks(seq![None::<int>, Some(7)]), 2, 1),
{
    let told = marks(seq![None::<int>, Some(7)]);
    assert(told =~= seq![true, false]);
    assert(told[0] && !told[1]);
    assert(told.contains(true) && told.contains(false));
    assert(told.drop_last() =~= seq![true]);
    assert(told.drop_last().drop_last() =~= Seq::<bool>::empty());
    reveal_with_fuel(nulls_in, 3);
}

}
