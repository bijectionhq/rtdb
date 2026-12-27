//! A reply is bound to one cut, and to one kind of branch where its order names the kind.

use vstd::prelude::*;

verus! {

/// Two cuts that one message states are the same cut.
proof fn a_statement_names_one_cut(
    position: Option<u64>, stated: Option<i64>, version: u64, time: Option<i64>, other_version: u64, other_time: Option<i64>,
)
    requires
        states(position, stated, version, time),
        states(position, stated, other_version, other_time),
    ensures
        version == other_version,
        time == other_time,
{
}

/// A cut without a position is refused whatever the evidence proves.
proof fn a_cut_without_a_position_names_none(stated: Option<i64>, version: u64, time: Option<i64>)
    ensures !states(None, stated, version, time),
{
}

/// An order that says how its child inherits accepts exactly one kind of branch. A silent one accepts both.
proof fn a_stated_filter_admits_one_kind(filtered: bool)
    ensures
        filter_agrees(Some(filtered), filtered),
        !filter_agrees(Some(filtered), !filtered),
        filter_agrees(None, filtered),
{
}

}
