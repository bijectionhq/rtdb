//! Composition laws for the calls of a hosted database, the classes of a storage request and the debt of derived copies.

use crate::{
    custody_w37_step::{self as custody, Debt}, database_step as database, hedge_step as hedge,
    lifecycle_w37_step::{self as lifecycle, Shape}, storage_step as storage,
};
use vstd::prelude::*;

verus! {

/// A read that is sent twice asks for no witness, so no second copy leaves a record.
proof fn a_read_that_is_sent_twice_records_nothing(exact: bool, record: bool)
    requires database::repeatable(exact, record),
    ensures database::unrecorded(record),
{
}

/// A copy that ends gives back exactly the place that it took.
proof fn a_copy_gives_its_place_back(tokens: u32, in_flight: u32, copy: u32, most: u32)
    ensures hedge::taken(tokens, in_flight, copy, most) matches Some((_, flying)) ==> flying - 1 == in_flight && flying <= most,
{
}

/// Whatever is earned, a full bucket pays for no more copies than it holds.
proof fn a_bucket_never_passes_its_bound(tokens: u32, earned: u32, most: u32, in_flight: u32, copy: u32, flights: u32)
    requires tokens <= most,
    ensures
        hedge::grown(tokens as int, earned as int, most as int) <= most,
        hedge::taken(tokens, in_flight, copy, flights) matches Some((left, _)) ==> left <= most,
{
}

/// Nineteen finished reads pay for no copy, and twenty pay for one.
proof fn a_copy_costs_twenty_reads()
    ensures
        hedge::taken(950, 0, 1_000, 10) is None,
        hedge::taken(1_000, 0, 1_000, 10) == Some((0u32, 1u32)),
{
}

/// The delay lies within its bounds, and bounding it again changes nothing.
proof fn a_delay_stays_within_its_bounds(latency: int, floor: int, ceiling: int)
    requires floor <= ceiling,
    ensures
        floor <= hedge::bounded(latency, floor, ceiling) <= ceiling,
        hedge::bounded(hedge::bounded(latency, floor, ceiling), floor, ceiling) == hedge::bounded(latency, floor, ceiling),
{
}

/// No cause, stated or not, settles a request that may have applied.
proof fn no_cause_settles_an_open_effect<C>(unknown: C, fact: Option<C>, kind: C)
    ensures storage::settled(true, unknown, storage::stated(fact, kind)) == unknown,
{
}

/// The live head has the turn after a cleanup that is still owed, and never twice in a row.
proof fn the_turns_alternate(owed: bool, live: bool)
    ensures
        lifecycle::cleaning(owed, live) ==> lifecycle::alternates(owed, lifecycle::cleaning(owed, live)),
        live ==> !lifecycle::alternates(owed, lifecycle::cleaning(owed, live)),
{
}

/// A prepared publication that staged nothing owes no cleanup, so its obligation holds no private object.
proof fn an_atomic_publication_holds_no_object(same_generation: bool, staged: usize, live_turn: bool, rejected: bool)
    requires
        lifecycle::accounted(custody::owed(Debt::Prepared { staged: false }, same_generation), staged, live_turn, rejected),
    ensures staged == 0, !live_turn, !rejected,
{
}

/// A visit leaves a time that the stored form of a retired obligation takes, and a deferral leaves none.
proof fn a_retired_obligation_keeps_its_visit(generation: u64, at: u64)
    ensures
        lifecycle::coherent(Shape::Retired, generation, 0, lifecycle::visited(true, false, at) is Some),
        !lifecycle::coherent(Shape::Retired, generation, 0, lifecycle::visited(true, true, at) is Some),
{
}

/// An obligation that was visited under a populated destination cannot be stored as one that was never published.
proof fn a_visited_obligation_is_not_bound(generation: u64, progress: usize, at: u64)
    ensures !lifecycle::coherent(Shape::Bound, generation, progress, lifecycle::visited(true, false, at) is Some),
{
}

}
