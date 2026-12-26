//! Composition laws for the decisions used by the six production callers.

use crate::{cells_step, cose_step, password_step, restore_step};
use vstd::prelude::*;

verus! {

/// A version stands under one key alone, since two places that hold the bytes of one version are the same place.
proof fn a_version_names_one_place(held: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires cells_step::same_bytes(held, one), cells_step::same_bytes(held, other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(held[i] == one[i]);
        assert(held[i] == other[i]);
    }
    assert(one =~= other);
}

/// Which of two byte strings is asked about first does not matter.
proof fn sameness_has_no_order(one: Seq<u8>, other: Seq<u8>)
    requires cells_step::same_bytes(one, other),
    ensures cells_step::same_bytes(other, one),
{
    assert forall|i: int| 0 <= i < other.len() implies #[trigger] other[i] == one[i] by {
        assert(one[i] == other[i]);
    }
}

/// A row that names no end holds at least as long as one that names any.
proof fn an_open_end_is_the_last(end: Option<i64>)
    ensures cells_step::end_of(end) <= cells_step::end_of(None),
{
}

/// Two answers about the holds never share a word, so a certificate says one thing alone.
proof fn a_word_stands_for_one_answer(one: cose_step::Rows, other: cose_step::Rows)
    requires cose_step::word_of(one) == cose_step::word_of(other),
    ensures one == other,
{
}

/// Two ids that name nothing are the same nil id.
proof fn ids_that_name_nothing_are_equal(one: Seq<u8>, other: Seq<u8>)
    requires one.len() == other.len(), !cose_step::some_set(one), !cose_step::some_set(other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(one[i] == 0);
        assert(other[i] == 0);
    }
    assert(one =~= other);
}

/// A hash that costs more KiB never needs less memory, so room for the costliest is room for each.
proof fn memory_grows_with_the_cost(one: u32, other: u32)
    requires one <= other,
    ensures password_step::cost(one) <= password_step::cost(other),
{
}

/// The cost of a simulation is less than that of a real hash.
proof fn a_simulation_costs_less()
    ensures password_step::cost(64) < password_step::cost(65536),
{
}

/// A reader that finds no fence holds a restore above no more than one that finds any, and so does no reader at all.
proof fn no_fence_holds_nothing(fence: Option<i64>)
    ensures
        restore_step::fenced_at(None) <= restore_step::fenced_at(Some(fence)),
        restore_step::fenced_at(Some(None)) <= restore_step::fenced_at(Some(fence)),
{
}

}
