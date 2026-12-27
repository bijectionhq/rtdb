//! Composition laws for the decisions used by the six production callers.

use crate::{carriage_step, desk_step, due_step, router_rows_step, routers_step, snapshot_step, ticket_step, vector_step};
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

/// A named target must survive in history even if the terminal cut agrees.
fn terminal_time_is_binding(head: u64, closing: snapshot_step::Closing, retained: i64, target: Option<bool>)
    requires closing.kept == Some(Some(retained)),
{
    let agrees = snapshot_step::time_agrees(Some(Some(retained)), Some(closing.recorded));
    let admitted = snapshot_step::admitted_keys(head, Some(closing), target);
    assert(admitted <==> agrees && closing.position <= head && closing.same_database && target != Some(false));
    let without_close = snapshot_step::admitted_keys(head, None, target);
    assert(without_close <==> target != Some(false));
}

/// A restore before the child was born can only be inherited, never a local restore.
fn inherited_marker_precedes_local_markers(
    spans: &[(u64, u64)], birth: u64, root: u64, floor: u64, head: u64, inherited: u64, i: usize,
) {
    let valid = snapshot_step::opening_admitted(birth, root, floor, head, spans, Some(inherited), true, true);
    if valid && i < spans.len() {
        assert(inherited <= root < spans@[i as int].1);
        assert(birth <= spans@[i as int].0 < spans@[i as int].1 <= head);
    }
}

/// A marker names one restore, so a list that holds has no marker twice.
proof fn a_marker_names_one_restore(restores: Seq<(u64, u64)>, birth: u64, head: u64, i: int, j: int)
    requires
        snapshot_step::restores_hold(restores, birth, head),
        0 <= i < restores.len(),
        0 <= j < restores.len(),
        restores[i].1 == restores[j].1,
    ensures
        i == j,
{
    if i < j {
        assert(restores[i].1 < restores[j].1);
    } else if j < i {
        assert(restores[j].1 < restores[i].1);
    }
}

/// The order of cut times goes one way: no cut comes before itself, and an earlier one stays earlier.
proof fn cut_times_are_ordered(one: Option<i64>, two: Option<i64>, three: Option<i64>)
    ensures
        !snapshot_step::earlier(one, one),
        snapshot_step::earlier(one, two) && snapshot_step::earlier(two, three) ==> snapshot_step::earlier(one, three),
{
}

/// An event that a cut holds is also held by each later cut.
proof fn a_later_cut_keeps_an_event(at: u64, cut: u64, later: u64, last: Option<u64>)
    requires
        snapshot_step::placed(at, cut, last),
        cut <= later,
    ensures
        snapshot_step::placed(at, later, last),
{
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

/// A head never goes back behind the time beside its witness, nor behind the witness.
proof fn a_head_keeps_both_times(witnessed: i64, beside: i64)
    ensures
        desk_step::later(Some(witnessed), beside) >= witnessed,
        desk_step::later(Some(witnessed), beside) >= beside,
        desk_step::later(None, beside) == beside,
{
}

}
