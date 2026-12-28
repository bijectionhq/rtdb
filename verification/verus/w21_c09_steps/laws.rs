//! Composition laws for the decisions used by the production callers.

use crate::{generation_step, peer_cache_step, revocations_step};
use vstd::prelude::*;

verus! {

/// No table outside the schema of routers holds one.
proof fn another_schema_holds_no_router(generations: bool, models: bool)
    ensures !generation_step::router_table(false, generations, models),
{
}

/// A readback of an unsettled write never supplies a row. A settled row retains its own identity.
fn only_a_settled_local_revocation_can_be_checked<T>(
    found: revocations_step::Found<T>, identity: u128, same_cell: bool,
) -> (out: Option<T>)
    ensures
        out is Some ==> same_cell && identity != 0,
        out matches Some(row) ==> (found == revocations_step::Found::Own(row)
            || found == revocations_step::Found::Other(Some(row))),
        found is Open ==> out is None,
{
    match revocations_step::settled_row(found) {
        Some(row) => revocations_step::identified_row(identity, same_cell, row),
        None => None,
    }
}

/// An earlier observation refuses nobody whom a later one admits.
proof fn a_revocation_is_never_taken_back(member: bool, earlier: bool, later: bool)
    requires earlier ==> later,
    ensures
        revocations_step::acts(member, later) ==> revocations_step::acts(member, earlier),
        !revocations_step::acts(member, true),
{
}

/// The peer reads the tag that was written.
proof fn a_tag_is_read_as_it_was_written(hit: bool)
    ensures
        peer_cache_step::known(peer_cache_step::tagged(hit)) is Hit <==> hit,
        peer_cache_step::known(peer_cache_step::tagged(hit)) is Miss <==> !hit,
{
}

/// A range that one peer serves in full is an answer that the other one takes.
proof fn a_served_range_is_taken(admitted: bool, start: u64, end: u64, limit: u64, maximum: int, stated: u32)
    requires
        peer_cache_step::serves(admitted, start, end, limit) is Part,
        limit <= maximum,
        stated == end - start,
    ensures peer_cache_step::fits(stated, maximum, start, end),
{
}

/// A process that the pool does not admit is told what one that asks for nothing is told.
proof fn an_outsider_learns_nothing(start: u64, end: u64, limit: u64)
    ensures
        peer_cache_step::serves(false, start, end, limit) is Nothing,
        peer_cache_step::serves(true, start, end, limit) is Whole <==> peer_cache_step::whole(start, end),
{
}

}
