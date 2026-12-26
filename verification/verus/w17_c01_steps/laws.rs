//! Composition laws for the decisions used by the six production callers.

use crate::{append_step, column_bindings_step, file_step, parts_step};
use vstd::prelude::*;

verus! {

/// A left copy of one object never passes for that of another whose temp names neither begin alike nor go on from one another.
proof fn a_left_copy_belongs_to_one_object(name: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires one.len() == other.len(), file_step::starts(name, one), file_step::starts(name, other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(name[i] == one[i]);
        assert(name[i] == other[i]);
    }
    assert(one =~= other);
}

/// What begins with a longer beginning begins with each part of it too.
proof fn a_beginning_has_its_own_beginnings(name: Seq<u8>, prefix: Seq<u8>, length: int)
    requires 0 <= length <= prefix.len(), file_step::starts(name, prefix),
    ensures file_step::starts(name, prefix.take(length)),
{
    let part = prefix.take(length);
    assert forall|i: int| 0 <= i < part.len() implies #[trigger] name[i] == part[i] by {
        assert(name[i] == prefix[i]);
    }
}

/// A commitment that is not stated is the empty one, so every two of them are the same.
proof fn commitments_that_state_nothing_are_equal(one: Seq<u8>, other: Seq<u8>)
    requires one.len() == other.len(), !append_step::some_set(one), !append_step::some_set(other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(one[i] == 0);
        assert(other[i] == 0);
    }
    assert(one =~= other);
}

/// The number of places that the ids of a union need does not depend on their order.
proof fn places_ignore_the_order_of_ids(most: usize, one: i8, other: i8)
    ensures
        parts_step::behind(parts_step::behind(most, one) as usize, other)
            == parts_step::behind(parts_step::behind(most, other) as usize, one),
{
}

/// An id that has its place keeps it when a later id is counted.
proof fn a_later_id_takes_no_place_away(most: usize, seen: i8, id: i8)
    requires seen < most,
    ensures seen < parts_step::behind(most, id),
{
}

/// Every search from one place finds the same scope, so an inner one always shadows those outside of it.
proof fn one_scope_is_innermost(shown: Seq<bool>, before: int, one: int, other: int)
    requires
        column_bindings_step::innermost(shown, before, one),
        column_bindings_step::innermost(shown, before, other),
    ensures one == other,
{
    if one < other {
        assert(!shown[other]);
    } else if other < one {
        assert(!shown[one]);
    }
}

/// The next step outward skips no scope that shows.
proof fn no_scope_between_two_steps_shows(shown: Seq<bool>, before: int, inner: int, outer: int, skipped: int)
    requires
        column_bindings_step::innermost(shown, before, inner),
        column_bindings_step::innermost(shown, inner, outer),
        outer < skipped < before, skipped != inner,
        skipped < shown.len(),
    ensures !shown[skipped],
{
}

/// A column that is hidden from wildcards alone is still found by its name, and an internal one by neither.
proof fn an_internal_column_is_found_by_nothing(excluded: bool, qualified: Option<bool>)
    ensures
        column_bindings_step::named(Some(column_bindings_step::HiddenColumn::ExplicitOnly)),
        !column_bindings_step::named(Some(column_bindings_step::HiddenColumn::Internal)),
        !column_bindings_step::starred(true, excluded, qualified),
{
}

}
