//! Composition laws for the decisions of write fingerprints, admissions, wire refusals and cursor pins.

use crate::{admission_roots_w41_step, backup_w41_step, submit_refusal_w41_step, write_intent_w41_step};
use vstd::prelude::*;

verus! {

/// Two writes with one verb are writes of one kind, so no insert or patch has the fingerprint of a put.
proof fn a_verb_tells_its_write<V>(one: (bool, bool), other: (bool, bool), put: V, inserted: V, patched: V)
    requires
        put != inserted, put != patched, inserted != patched,
        !(one.0 && one.1), !(other.0 && other.1),
        write_intent_w41_step::verb(one.0, one.1, put, inserted, patched)
            == write_intent_w41_step::verb(other.0, other.1, put, inserted, patched),
    ensures one == other,
{
}

/// An admission that covers the observed roots covers every earlier version of them.
proof fn an_admission_covers_what_its_floor_covers(version: u64, floor: u64, earlier: u64)
    requires
        admission_roots_w41_step::covering(true, true, true, version, floor),
        admission_roots_w41_step::covering(true, true, true, floor, earlier),
    ensures admission_roots_w41_step::covering(true, true, true, version, earlier),
{
}

/// Of two versions of one authority one covers the other, and both do only where they are the same.
proof fn versions_of_one_authority_are_ordered(one: u64, other: u64)
    ensures
        admission_roots_w41_step::covering(true, true, true, one, other)
            || admission_roots_w41_step::covering(true, true, true, other, one),
        admission_roots_w41_step::covering(true, true, true, one, other)
            && admission_roots_w41_step::covering(true, true, true, other, one) ==> one == other,
{
}

/// Two refusals that are read alike named the same guard and the same floor.
proof fn a_retired_basis_is_read_as_it_was_told(one: (Option<u32>, Option<u64>), other: (Option<u32>, Option<u64>))
    requires
        submit_refusal_w41_step::retired(one.0, one.1) is Some,
        submit_refusal_w41_step::retired(one.0, one.1) == submit_refusal_w41_step::retired(other.0, other.1),
    ensures one == other,
{
}

/// The cursor before the first commit holds at least as much history as the cursor of any commit.
proof fn the_first_cursor_holds_the_most(time: Option<i64>)
    ensures backup_w41_step::standing_at(None) <= backup_w41_step::standing_at(time),
{
}

}
