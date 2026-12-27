//! What the decisions of the production callers hold together.

use crate::act_step::short_after;
use crate::event_projection_step::{Reading, reading, reads, within, places_within};
use crate::marker_step::{named, names_markers};
use vstd::prelude::*;

verus! {

/// An act counts as stopped short only where it was asked, however often it looks.
proof fn no_look_marks_an_act_that_was_not_asked(asked: bool, short: bool)
    requires short ==> asked,
    ensures
        short_after(asked, short) ==> asked,
        short_after(asked, short_after(asked, short)) == short_after(asked, short),
{
}

/// A request that comes after the act stopped short takes nothing back.
proof fn an_act_that_stopped_short_stays_so(first: bool, later: bool, short: bool)
    requires short_after(first, short),
    ensures short_after(later, short_after(first, short)),
{
}

/// The markers have one table.
proof fn two_marker_tables_are_one(schema: Seq<u8>, table: Seq<u8>, other_schema: Seq<u8>, other_table: Seq<u8>)
    requires names_markers(schema, table), names_markers(other_schema, other_table),
    ensures schema == other_schema, table == other_table,
{
    assert(schema =~= other_schema);
    assert(table =~= other_table);
}

/// The reserved schema is no marker table by itself: a name with other letters holds none.
proof fn a_table_without_twelve_letters_holds_no_marker(schema: Seq<u8>, table: Seq<u8>)
    requires table.len() != 12,
    ensures !names_markers(schema, table),
{
}

/// A cell that nobody can read and an empty list name the same units, so neither answer tells them apart.
proof fn an_unreadable_cell_names_what_an_empty_one_does<T>(units: Vec<T>)
    requires units@.len() == 0,
    ensures named(Some(units)) == named::<T>(None),
{
    assert(named(Some(units)) =~= named::<T>(None));
}

/// A projection that goes down to a part of a value has found the value in its form.
proof fn parts_are_read_only_of_their_form<P, F>(parts: Option<P>, form: Option<F>)
    ensures
        reads(parts, form) is Part ==> parts is Some && form is Some,
        reads(parts, form) is Whole ==> parts is None,
{
}

/// A wrong form is an error only on the partial path. A valid container carries its own child plan.
fn reading_preserves_the_child_plan<P, F>(parts: Option<P>, form: Option<F>) {
    let read = reading(parts, form);
    proof {
        parts_are_read_only_of_their_form(parts, form);
        assert(read is WrongForm <==> parts is Some && form is None);
        assert(read matches Reading::Part(p, f) ==> parts == Some(p) && form == Some(f));
    }
}

/// A wider page still has every place that a narrower one has.
proof fn a_wider_page_keeps_the_wanted_places(positions: Seq<usize>, narrow: usize, wide: usize)
    requires within(positions, narrow), narrow <= wide,
    ensures within(positions, wide),
{
    assert forall|at: int| 0 <= at < positions.len() implies #[trigger] positions[at] < wide by {
        assert(positions[at] < narrow);
    }
}

/// An extended page supplies a clone for every requested occurrence, including repeated positions.
fn repeated_columns_of_a_wider_page<T: Clone>(positions: &[usize], columns: &[T], narrow: usize)
    requires within(positions@, narrow), narrow <= columns@.len(),
{
    let _ = columns.len();
    proof { a_wider_page_keeps_the_wanted_places(positions@, narrow, columns@.len() as usize); }
    let selected = places_within(positions, columns);
    assert(selected is Some);
    if let Some(page) = selected {
        proof {
            assert(page@.len() == positions@.len());
            assert forall|i: int| 0 <= i < positions@.len() implies
                cloned(columns@[positions@[i] as int], #[trigger] page@[i]) by {}
        }
    }
}

}
