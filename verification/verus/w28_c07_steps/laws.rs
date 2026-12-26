//! Composition laws for the decisions used by the two production callers.

use crate::{generation_step, remembered_rows_step};
use vstd::prelude::*;

verus! {

/// The rows that are held stay within the bound, whether the added one was known or not.
proof fn an_added_row_keeps_the_bound(held: int, known: bool, bound: int)
    requires 0 <= held <= bound, 0 < bound,
    ensures remembered_rows_step::held_after(held, known, bound) <= bound,
{
}

/// A known row that is added again makes nothing go, however often it is replaced.
proof fn a_known_row_takes_its_own_place(held: int, bound: int)
    ensures remembered_rows_step::held_after(held, true, bound) == held,
{
}

/// The row that was added is held itself, even where all others went for it.
proof fn an_added_row_is_held(held: int, known: bool, bound: int)
    requires 0 <= held, known ==> 0 < held,
    ensures remembered_rows_step::held_after(held, known, bound) >= 1,
{
}

/// Two reads that show one generation both read the table while it stands, and by definitions after the same drop.
proof fn one_generation_is_of_one_drop(one: (bool, u64), other: (bool, u64))
    requires
        generation_step::shown(Some(one)) is Some,
        generation_step::shown(Some(one)) == generation_step::shown(Some(other)),
    ensures !one.0, !other.0, one.1 == other.1,
{
}

/// A table without a definition line reads like one whose definition follows no drop.
proof fn a_table_without_a_line_was_never_dropped()
    ensures generation_step::shown(None) == generation_step::shown(Some((false, 0))),
{
}

}
