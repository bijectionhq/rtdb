//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {





/// Two installations state the same bytes only where they have one name.
proof fn a_statement_names_one_installation(domain: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires domain + one == domain + other,
    ensures one == other,
{
    assert((domain + one).skip(domain.len() as int) =~= one);
    assert((domain + other).skip(domain.len() as int) =~= other);
}

/// The place behind the header of a cursor is the one that was written there.
proof fn a_cursor_gives_its_place_back(header: Seq<u8>, after: Seq<u8>)
    ensures (header + after).skip(header.len() as int) == after,
{
    assert((header + after).skip(header.len() as int) =~= after);
}



/// Two cuts that are told alike are one cut.
proof fn cuts_are_told_apart(one: u64, one_time: Option<i64>, other: u64, other_time: Option<i64>)
    requires anomaly_step::told(one, one_time) == anomaly_step::told(other, other_time),
    ensures one == other, one_time == other_time,
{
}

/// Where the verdict does not wait, no finding is told as a staging that is still under way.
proof fn a_verdict_to_go_on_tells_of_no_staging(found: collector_step::Found)
    ensures !collector_step::is_staged(found, false),
{
}

/// No process without a node, and no reader, has the tenure that an attach needs.
proof fn only_one_role_has_tenure(role: handle_step::Role)
    ensures handle_step::has_tenure(role) ==> !(role is Reader) && !(role is NoNode),
{
}

}
