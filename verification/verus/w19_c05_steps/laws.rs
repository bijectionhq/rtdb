//! Composition laws for the decisions used by the production callers.

use vstd::prelude::*;
use crate::{anomaly_step, arguments_step, backfill_span, backfill_step, collector_step, handle_step, place_census_step};

verus! {

/// Neither a feed grant nor an independent sole send can settle key-relative or recorded evidence.
fn exchange_projection_is_scoped(
    read: bool, granted: bool, route: crate::status_admission::Route, closed: bool,
    covered: bool, relative: bool, recorded: bool, open_effect: bool,
) {
    let scoped = crate::status_admission::projects_exchange(read, granted, route, closed);
    let detail = crate::verdict_step::project(covered, relative, recorded, open_effect);
    assert(scoped && detail ==> !closed && !relative && !recorded && open_effect && covered);
    assert(scoped ==> read == granted);
    assert(scoped && read ==> route is ReplyEffect);
    assert(route is Unanswered || route is RetryUnverifiable ==> !scoped);
}

/// An unverifiable header decides the position even if a decoded detail names a different one.
fn header_owns_the_receipt(count: usize, position: Option<u64>, body: Option<u64>) {
    let whole = crate::status_admission::whole_status(count, true, true, true);
    if whole {
        let selected = crate::status_admission::receipt_position(Some(position), body);
        assert(count == 1 && selected == position);
    }
    let absent = crate::status_admission::receipt_position(None, body);
    assert(absent == body);
}

fn a_final_request_needs_an_unrecorded_writer_verdict(
    unread: bool, repeat: Option<i32>, other: i32, recorded: bool, nothing: bool, unapplied: bool,
) {
    let at_head = crate::verdict_step::final_request(unread, repeat, other);
    let final_reply = crate::verdict_step::judged(at_head, recorded, nothing, unapplied);
    let projected = crate::verdict_step::project(nothing, false, recorded, !unapplied);
    assert(final_reply <==> (unapplied && !nothing && !recorded && !unread
        && (repeat is None || repeat == Some(other))));
    assert(!(projected && final_reply));
    assert(recorded ==> !projected && !final_reply);
}

fn a_founder_raise_at_the_last_revision_can_only_replay(requested: u64, reply: u64, bound: Option<u64>) {
    let accepted = crate::founder_step::answers_raise(u64::MAX, requested, reply, bound);
    assert(accepted <==> (reply == u64::MAX && bound == Some(requested)));
}

fn reachable_drops_need_a_guard(before: u64, default_time: bool, required: bool) {
    let dropped = backfill_span::reachable_drop(before, default_time);
    let missing = backfill_span::missing_means_backfill(required, dropped);
    let nullable = backfill_span::may_lack_column(dropped, false);
    assert(missing <==> (required && (before == 0 || default_time)));
    assert(nullable ==> !missing);
}

fn backfill_charges_never_wrap(prior: usize, name: usize, header: usize, value: usize, stored: usize) {
    let retyped = backfill_span::retyped_bytes(prior, name);
    let total = backfill_span::column_bytes(retyped, name, header, value, stored);
    assert(total >= retyped && retyped >= prior);
    assert(total == usize::MAX || total == prior + 2 * name + 384 + header + value + stored);
}

fn substituted_cells_preserve_their_roles(columns: usize, cell: u32, literal: u32) {
    let inputs = backfill_step::goes_beneath(columns, Some((cell, literal)));
    if let Some((stored, fallback)) = inputs {
        assert(columns == 1 && stored == cell && fallback == literal);
    }
}

fn charges_add_in_any_order(one: usize, other: usize) {
    let forward = arguments_step::plus(one, other);
    let reverse = arguments_step::plus(other, one);
    assert(forward == reverse);
}

fn a_charge_never_falls(held: usize, extra: usize) {
    if let Some(total) = arguments_step::plus(held, extra) {
        assert(total >= held && total >= extra);
    }
}

fn an_entry_is_charged_by_its_text(held: usize, key: usize, value: usize) {
    let first = arguments_step::with_entry(held, key, value);
    let swapped = arguments_step::with_entry(held, value, key);
    assert(first == swapped);
    if let Some(total) = first {
        assert(total >= held + key + value + 128);
    }
}

fn a_single_row_limit_admits_one_row(rows: usize) {
    let (height, width) = arguments_step::single_row_limits();
    let present = arguments_step::has_first_row(rows);
    let too_many = arguments_step::row_breach(rows, height);
    let full = arguments_step::batch_breach(65535, width);
    let over = arguments_step::batch_breach(65536, width);
    assert((present && !too_many) <==> rows == 1);
    assert(!full && over);
}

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



fn every_cursor_that_is_written_can_be_read(header: Vec<u8>, after: &[u8], maximum: usize)
    requires header@.len() == 64, 0 < after@.len() <= maximum, maximum <= usize::MAX - 64,
{
    let width = place_census_step::header_width(24);
    let bound = place_census_step::most_cursor_bytes(width, maximum);
    let bytes = place_census_step::cursor_bytes(header, after);
    assert(bytes@.len() <= bound);
    assert(bytes@.skip(width as int) =~= after@);
    let admissible = place_census_step::names_place(bytes.len() - width, maximum);
    assert(admissible);
}

fn a_hold_was_kept_at_earlier_floors(cursor: bool, at: Option<u64>, after: Option<u64>, low: u64, high: u64)
    requires low <= high,
{
    let later = place_census_step::live_hold(cursor, at, after, high);
    let earlier = place_census_step::live_hold(cursor, at, after, low);
    if let Some(pair) = later {
        assert(earlier == Some(pair));
    }
}

/// Two cuts that are told alike are one cut.
proof fn cuts_are_told_apart(one: u64, one_time: Option<i64>, other: u64, other_time: Option<i64>)
    requires anomaly_step::told(one, one_time) == anomaly_step::told(other, other_time),
    ensures one == other, one_time == other_time,
{
}

fn a_born_issuer_needs_positive_admission(fork: Option<bool>, admitted: bool) {
    let read = collector_step::needs_admission(fork);
    let release = collector_step::may_lack_birth(fork, if read { Some(admitted) } else { None });
    let missing = collector_step::may_lack_birth(fork, None);
    assert(release <==> (fork == Some(false) || admitted));
    assert(!missing <==> read);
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
