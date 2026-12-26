//! What the decisions of the production callers hold together.

use crate::act_step::short_after;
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

/// A wider page still has every place that a narrower one has.
proof fn a_wider_page_keeps_the_wanted_places(positions: Seq<usize>, narrow: usize, wide: usize)
    requires within(positions, narrow), narrow <= wide,
    ensures within(positions, wide),
{
    assert forall|at: int| 0 <= at < positions.len() implies #[trigger] positions[at] < wide by {
        assert(positions[at] < narrow);
    }
}

}
