//! Composition laws for the decisions used by their production callers.

use crate::{maintenance_step, read_step, restore_step, route_feed_step, transition_step};
use vstd::prelude::*;

verus! {

/// A stationary restore consumes no ordinal, even at the last representable head.
fn only_a_rewind_marks(cap: u64, head: u64) {
    let target = crate::family_step::restore_target(true, cap, head, 0, false, true);
    match target {
        crate::family_step::RestoreTarget::Unchanged => {
            let marker = transition_step::restore_marker(false, head);
            assert(cap == head && marker is None);
        },
        crate::family_step::RestoreTarget::Rewind(next) => {
            let marker = transition_step::restore_marker(true, next);
            assert(cap < head && marker == Some(next) && next == head + 1);
        },
        crate::family_step::RestoreTarget::Invalid => { assert(cap > head); },
        crate::family_step::RestoreTarget::Retired => { assert(false); },
        crate::family_step::RestoreTarget::Exhausted => { assert(cap < head && head == u64::MAX); },
    }
}

/// A member that switched identities or ledgers cannot publish another member's resolution.
fn a_resolution_belongs_to_its_ledger(same_member: bool, same_ledger: bool, before: u64, after: u64) {
    let owns = transition_step::owes_here(same_member, same_ledger);
    let control = transition_step::after_control(same_member, before, after);
    assert(owns <==> (!(control is Reject) && same_ledger));
    assert(owns && before != after ==> control is Observe);
}

/// M59. Writing the cursor preserves the cell and pool checked by Cursor::open and the entire resume point.
fn snapshot_cursor_round_trip<Q, K>(question: (Q, Q), start: (u64, K)) -> (out: ((Q, Q), (u64, K)))
    ensures out == (question, start),
{
    route_feed_step::cursor_binding(route_feed_step::cursor_fields(question, start))
}

/// M59 in the other direction, at the protobuf field boundary before serialization.
fn snapshot_cursor_canonical<Q, K>(fields: (Q, u64, K, Q)) -> (out: (Q, u64, K, Q))
    ensures out == fields,
{
    let (question, start) = route_feed_step::cursor_binding(fields);
    route_feed_step::cursor_fields(question, start)
}

/// A continuation with no row cannot be treated as an absent cursor.
fn an_empty_route_key_is_refused(position: u64) {
    let names = route_feed_step::names_row(0);
    let opened = if names { Some(position) } else { None };
    let start = route_feed_step::snapshot_start(true, opened);
    assert(start is Refused);
}

/// Even generation zero cannot turn a database event into a pool event.
fn route_and_pool_identities_are_disjoint(database: &[u8; 16], generation: u64) {
    let route = route_feed_step::event_identity(Some((database, generation)));
    let pool = route_feed_step::event_identity(None);
    assert(route.0@.len() == 16 && route.1 == generation);
    assert(route.0@ != pool.0@ && pool.1 == 0);
}

/// The generation of a route starts at one, so no entry of a route is told as one of a whole pool.
proof fn an_entry_of_a_route_is_not_told_as_one_of_a_pool(generation: u64)
    requires generation > 0,
    ensures route_feed_step::told_generation(Some(generation)) != route_feed_step::told_generation(None),
{
}

/// A cursor that opens for nothing never starts the listing over.
proof fn a_refused_cursor_never_starts_over<S>(opened: Option<S>)
    ensures !(route_feed_step::start_of(true, opened) is First),
{
}

/// Whoever may not ask is told so, whatever the node could have answered.
proof fn no_watch_is_told_only_to_a_capability<C, W>(capability: Option<C>, watch: Option<W>)
    ensures route_feed_step::gate(capability, watch) is Unavailable ==> capability is Some,
{
}

/// A second marker after the first also lies strictly above the original cap.
fn markers_advance(cap: i64, first: i64, second: i64) -> (out: bool)
    ensures out ==> cap < second < i64::MAX,
{
    restore_step::marker_time(cap, first) && restore_step::marker_time(first, second)
}

/// The bytes that are missing to a merge are exactly those that make it fit.
proof fn the_missing_bytes_are_enough(needed: int, held: int)
    ensures maintenance_step::shortage(needed, held + maintenance_step::shortage(needed, held)) == 0,
{
}

/// The length of a posting tells how many components it has, so a probe of another width never reads it.
proof fn a_posting_has_one_width(one: int, other: int)
    requires
        0 <= one,
        0 <= other,
        read_step::posting_bytes(one) == read_step::posting_bytes(other),
    ensures one == other,
{
}

/// A read with overlays is not the cut that a router was calibrated on, so it asks none.
proof fn overlays_never_ask_a_router(limit: usize, approximate: bool, same_time: bool, embedded: bool)
    ensures !read_step::routed(limit, approximate, read_step::pinned(true, true, same_time, true, true), embedded),
{
}

/// A probe that has read enough has still read enough at the next cell, or with more nominations.
proof fn enough_stays_enough(cell: usize, next: usize, budget: usize, held: usize, more: usize, prior: usize, least: usize)
    requires
        read_step::enough(cell, budget, held, prior, least),
        cell <= next,
        held <= more,
    ensures read_step::enough(next, budget, more, prior, least),
{
}

}
