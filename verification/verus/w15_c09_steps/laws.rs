//! Composition laws for the decisions used by the six production callers.

use crate::{carriage_step, desk_step, due_step, router_rows_step, routers_step, ticket_step, vector_step};
use vstd::prelude::*;

verus! {

/// M59 for the ticket width and the five firing fields after CBOR item decoding.
fn writing_a_firing_keeps_the_deadline_event_generation_and_certificate(firing: ticket_step::Firing)
    -> (out: Option<ticket_step::Firing>)
    ensures out == Some(firing),
{
    let (width, times, ids, certificate) = ticket_step::write_firing(firing);
    let valid = ticket_step::ticket_width(width);
    assert(valid);
    let trailing = ticket_step::read_firing(times, ids, certificate, false);
    assert(trailing is None);
    ticket_step::read_firing(times, ids, certificate, true)
}

/// The request retry tag identifies precisely the router changes admitted under suspension.
fn suspension_follows_the_router_tag(kind: routers_step::ChangeKind) -> (out: (u8, bool))
    ensures out.1 <==> (out.0 == 2 || out.0 == 3),
{
    (routers_step::request_tag(kind), routers_step::router_erases(kind))
}

/// Requests of two kinds never share a retry key by their tag.
proof fn a_tag_names_one_kind(one: routers_step::ChangeKind, other: routers_step::ChangeKind)
    ensures
        routers_step::tag(one) == routers_step::tag(other) ==> one == other,
{
}

/// An activation is always a move of the readers, at the same version.
proof fn an_activation_moves_readers(phase: router_rows_step::Phase, at: u64)
    ensures
        router_rows_step::activated(phase, at) is Some ==> router_rows_step::moved(phase, at) == router_rows_step::activated(phase, at),
{
}

/// The id of a deeper path begins later, so no path overlaps the id after it.
proof fn a_deeper_path_ends_later(depth: int, deeper: int)
    requires
        0 <= depth < deeper,
    ensures
        vector_step::after_path(depth) + 4 <= vector_step::after_path(deeper),
{
}

/// One count of bytes holds the bits of a code.
proof fn a_code_has_one_size(one: int, other: int, dimensions: int)
    requires
        vector_step::holds_bits(one, dimensions),
        vector_step::holds_bits(other, dimensions),
    ensures
        one == other,
{
}

/// A request that takes no approximate answer never gets one.
proof fn an_exact_request_is_exact_or_refused(excluded: bool, certified: bool)
    ensures
        vector_step::ends(excluded, certified, false) is Exact || vector_step::ends(excluded, certified, false) is Refused,
{
}

/// A doubt that stands is told in every form.
proof fn a_doubt_is_always_told(names_fields: bool)
    ensures
        carriage_step::told(names_fields, true),
{
}

/// A deadline that comes later is never told as an earlier one.
proof fn told_times_keep_their_order(one: int, other: int)
    requires
        one <= other,
    ensures
        due_step::clamped(one) <= due_step::clamped(other),
{
}

}
