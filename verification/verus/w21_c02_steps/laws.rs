//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {




/// After a read paid what it owed, its budget covers all that it holds.
proof fn a_paid_budget_covers_what_is_held(held: int, charged: int)
    requires 0 <= held, 0 <= charged,
    ensures charged + carriers_step::due(held, charged) >= held,
{
}

/// A version that is let go takes the bytes with it that it brought.
proof fn a_version_let_go_gives_its_bytes_back(held: int, more: int)
    requires 0 <= held, 0 <= more, held + more <= usize::MAX,
    ensures carriers_step::floored(carriers_step::capped(held, more), more) == held,
{
}

/// A transaction behind the ones of a commit does not change whether it holds its local one.
proof fn a_longer_commit_still_holds_its_local_one(local: Option<usize>, held: nat, more: nat)
    requires record_step::names_held(local, held), held <= more,
    ensures record_step::names_held(local, more),
{
}

/// Two producers never share a space.
proof fn two_allocations_have_two_names(one: Seq<u8>, other: Seq<u8>)
    requires
        one.len() == 16, other.len() == 16,
        coord_step::produced(one) == coord_step::produced(other),
    ensures one == other,
{
    assert(coord_step::produced(one).subrange(16, 32) =~= one);
    assert(coord_step::produced(other).subrange(16, 32) =~= other);
}



{
}

}
