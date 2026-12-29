//! Composition laws for the decisions used by production callers.

use crate::{carriage_step, desk_step, router_rows_step, routers_step, vector_step};
use vstd::prelude::*;

verus! {

fn an_unarmed_entry_preserves_the_earliest_deadline(first: i64, second: i64)
    -> (out: Option<i64>)
    ensures out == Some(if first < second { first } else { second }),
{
    let held = desk_step::earliest_step(Some(first), Some(second));
    desk_step::earliest_step(held, None)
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

}
