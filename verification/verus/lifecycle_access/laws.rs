use vstd::prelude::*;

use crate::access_step::{AccessVerb, Reach, admitted, lifecycle_admitted, name_under};

verus! {

pub open spec fn stops_or_ends(verb: AccessVerb) -> bool {
    verb is Suspend || verb is ReadSuspension || verb is Resume || verb is Drop || verb is Restore
}

/// Without Recover no chain stops, wakes, rewinds or ends a database, nor learns that one is stopped, whatever else it holds.
pub proof fn only_recover_stops_a_database(bits: u8, verb: AccessVerb)
    requires
        stops_or_ends(verb),
        bits & 8 == 0,
    ensures
        !admitted(bits, verb),
{
}

/// A chain that may order a Drop may take the suspension that the Drop needs, read it and give it up again.
pub proof fn who_may_drop_may_suspend(bits: u8)
    requires
        admitted(bits, AccessVerb::Drop),
    ensures
        admitted(bits, AccessVerb::Suspend),
        admitted(bits, AccessVerb::ReadSuspension),
        admitted(bits, AccessVerb::Resume),
{
}

/// A chain over one database or over ranges admits no lifecycle verb that the same bits over the cell do not.
pub proof fn a_narrower_chain_gets_no_more(reach: Reach, bits: u8, verb: AccessVerb)
    requires
        lifecycle_admitted(reach, bits, verb),
    ensures
        lifecycle_admitted(Reach::Cell, bits, verb),
{
}

/// A chain over one database creates only with Recover and splits only with Shape. Neither bit gives what the other does.
pub proof fn a_chain_over_one_database_creates_with_recover_and_splits_with_shape(bits: u8)
    ensures
        lifecycle_admitted(Reach::Database, bits, AccessVerb::Create) == (bits & 8 != 0),
        lifecycle_admitted(Reach::Database, bits, AccessVerb::Split) == (bits & 4 != 0),
{
}

/// Two chains over different databases never bind one name. Every database id is written with the same number of bytes.
pub proof fn two_owners_want_no_common_name(one: Seq<u8>, other: Seq<u8>, name: Seq<u8>)
    requires
        one.len() == other.len(),
        name_under(one, name),
        name_under(other, name),
    ensures
        one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(name[i] == one[i]);
        assert(name[i] == other[i]);
    }
    assert(one =~= other);
}

} // verus!
