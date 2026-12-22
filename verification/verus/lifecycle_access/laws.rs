use vstd::prelude::*;

use crate::access_step::{AccessVerb, admitted};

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

} // verus!
