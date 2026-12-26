//! Composition laws for the decisions used by the six production callers.

use crate::{egress_step, generation_step, optimizer_step, peer_cache_step, revocations_step};
use vstd::prelude::*;

verus! {

/// An answer without a cutoff lives on. One whose cutoff lapsed tells nothing more.
proof fn only_a_present_cutoff_can_lapse<T>(cutoff: T)
    ensures
        egress_step::holds(None),
        !egress_step::holds(Some(false)),
        egress_step::told(egress_step::holds(Some(false)), cutoff) is None,
{
}

/// The relay, the release and the custody of an answer give the same first bound in either grouping.
proof fn the_first_bound_ignores_the_grouping<T>(relay: Option<T>, release: Option<T>, custody: Option<T>)
    ensures
        egress_step::first(egress_step::first(relay, release), custody)
            == egress_step::first(relay, egress_step::first(release, custody)),
{
}

/// No table outside the schema of routers holds one.
proof fn another_schema_holds_no_router(generations: bool, models: bool)
    ensures !generation_step::router_table(false, generations, models),
{
}

/// A window without entries costs nothing, however many ranges it has, and every other window costs more.
proof fn an_empty_window_is_the_cheapest(ranges: int, entries: int, others: int)
    requires entries > 0, others >= 0,
    ensures
        optimizer_step::cost(0, ranges) == (0int, 0int),
        optimizer_step::cost(0, ranges).0 < optimizer_step::cost(entries, others).0,
{
}

/// A step that keeps within its cap never spends more than the allowance, and what it leaves is exactly the rest.
proof fn a_capped_step_keeps_the_allowance(before: int, allowance: int, after: int)
    requires 0 <= before <= after <= optimizer_step::cap(before, allowance), allowance >= 0,
    ensures ({
        let used = optimizer_step::rest(after, before);
        used <= allowance && optimizer_step::rest(allowance, used) + used == allowance
    }),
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
