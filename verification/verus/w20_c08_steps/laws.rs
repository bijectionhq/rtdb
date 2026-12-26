//! What the steps of the production callers give together.

use crate::{control_members_step, metadata_step, paged_step, scalar_list_step, turns_step, unnest_step};
use crate::turns_step::{TicketCheck, TicketHistory, TicketStatus};
use vstd::prelude::*;

verus! {

/// Each published version returns exactly its bucket, encoded object key and provider version.
fn published_version_round_trip<T, E>(bucket: T, key: T, version: T) -> (out: Option<(T, T, T)>)
    ensures out == Some((bucket, key, version)),
{
    let stored = crate::version::write::<T, E>(bucket, key, version);
    crate::version::read(stored)
}

/// A caller that names a seat neither writes nor removes a record of a data pool.
proof fn a_seat_touches_no_record<T>()
    ensures
        control_members_step::expected::<T>(true, None) is None,
        control_members_step::withdrawn::<T>(false, None) is Nothing,
{
}

/// What is written into the roster is looked for there, and what is written into a record in the record.
proof fn a_write_is_found_where_it_was_made<A>(control_pool: bool, endpoint: A)
    ensures
        control_members_step::route(true, control_pool, Some(endpoint)) is Seat
            <==> control_members_step::place(control_pool) is Roster,
        control_members_step::route(true, control_pool, Some(endpoint)) is Record
            <==> control_members_step::place(control_pool) is Record,
{
}

/// A list says that it holds values as soon as one of its elements is one.
proof fn a_value_is_always_seen(len: usize, nulls: usize)
    requires nulls < len,
    ensures scalar_list_step::seen(len, nulls) is SomeNull || scalar_list_step::seen(len, nulls) is NoNull,
{
}

/// The pages of a part hold all of it, and less than one page besides.
proof fn pages_cover_what_they_are_read_for(bytes: int)
    requires 0 <= bytes,
    ensures bytes <= paged_step::paged(bytes) < bytes + 65_536,
{
}

/// The cost of a read never falls when the read grows.
proof fn a_longer_read_costs_no_less(one: int, other: int)
    requires 0 <= one <= other,
    ensures paged_step::capped(paged_step::paged(one)) <= paged_step::capped(paged_step::paged(other)),
{
}

/// A run that is read by pages costs less to search than to read.
proof fn searches_pay_for_pages(length: u64, searches: u64)
    ensures
        paged_step::front_plan_of(length, searches) is ByPages <==> !paged_step::small(length) && searches < length,
{
}

/// A conflict of this database is never answered with a succession.
proof fn own_conflicts_name_no_successor<S>(succession: Option<S>, predecessor: u64, position: u64)
    ensures !(turns_step::origin(true, succession, predecessor, position) is Succeeded),
{
}

/// An absent ticket never requires a head read, and a disabled authority never judges a supplied ticket.
fn policy_selects_the_supplied_ticket(fixed: bool, limited: bool, ticket: Option<u64>) {
    let disabled = turns_step::disables_turns(fixed, limited);
    let check = turns_step::ticket_check(ticket, disabled);
    assert(check is Absent <==> ticket is None);
    assert(check is Disabled <==> ticket is Some && fixed && !limited);
    if let Some(sequence) = ticket {
        assert(check == TicketCheck::Judge(sequence) <==> !fixed || limited);
    }
}

/// A local fence includes the marker itself and carries the original restore evidence.
fn local_fences_are_inclusive(sequence: u64, at: u64, mark: u64) {
    let history = TicketHistory::<u64, u64>::Local(Some((at, mark)));
    let status = turns_step::ticket_status(history, sequence);
    assert(status == TicketStatus::Restored(mark) <==> sequence <= at);
    assert(status is Unfenced <==> sequence > at);
    assert(!(status is Succeeded));
}

/// Changing the predecessor's sequence cannot turn a succession into a local restore.
fn a_foreign_ticket_keeps_its_succession(sequence: u64, succession: Option<u64>) {
    let history = TicketHistory::<u64, u64>::Foreign(succession);
    let status = turns_step::ticket_status(history, sequence);
    assert(!(status is Restored));
    assert(status is Unfenced <==> succession is None);
    if let Some(cut) = succession {
        assert(status == TicketStatus::Succeeded(cut));
    }
}

/// The bounds that a page takes from an erase let every reader see that it may hold one.
proof fn an_erase_shows_in_its_bounds(from: i64, to: i64)
    ensures ({
        let span = metadata_step::bears_on(true, from, to);
        metadata_step::all_time(span.0, span.1)
    }),
{
}

/// A page whose ids are one row's holds that id and no other.
proof fn the_ids_of_one_row_hold_it_alone(row: u128, iid: u128)
    ensures metadata_step::holds_within(Some((row, row)), iid) <==> iid == row,
{
}

/// An outer unnest adds to an inner one exactly the rows that the inner one drops.
proof fn an_outer_unnest_keeps_what_an_inner_one_drops(count: usize)
    ensures
        unnest_step::output(count, true) is Absent <==> unnest_step::output(count, false) is Nothing,
        unnest_step::output(count, true) is Elements <==> unnest_step::output(count, false) is Elements,
{
}

}
