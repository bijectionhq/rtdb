//! Composition across database reads, handles, the erase audit, SQL sections, the lifecycle desk and restore records.

use crate::{content_step, handle_step, operations_step, read_files_step, record_step, sql_step};
use vstd::prelude::*;

verus! {

fn data_replacement_names_the_exact_prior<T>(issuer: u128, author: Option<u128>, writes: bool, prior: Option<T>) {
    let ours = content_step::own_patch(issuer, author);
    if ours {
        assert(author == Some(issuer));
        let removed = content_step::prior_data(writes, prior);
        assert((removed is Err) <==> (writes && prior is None));
        assert((removed == Ok(None)) <==> !writes);
        assert(removed matches Ok(Some(key)) ==> prior == Some(key));
    } else {
        assert(author != Some(issuer));
    }
}

fn a_complete_hold_report_requires_both_scans(ledger: bool, wakes: Option<bool>, found: usize, limit: usize) {
    let whole = handle_step::hold_scan_complete(ledger, wakes);
    let more = handle_step::more_holds(whole, found, limit);
    assert(!more <==> (ledger && wakes == Some(true) && found <= limit));
    let failed = handle_step::more_holds(false, 0, limit);
    assert(failed);
}

proof fn bounded_search_is_by_unit(attached: bool, unnamed: Option<u64>)
    requires content_step::bounded(attached, unnamed),
    ensures
        content_step::by_unit(attached, unnamed),
        unnamed != Some(u64::MAX),
{
}

proof fn a_reading_that_holds_outranks_all(read: content_step::Read)
    ensures
        content_step::rank(read) <= content_step::rank(content_step::Read::Holds),
        content_step::rank(read) >= content_step::rank(content_step::Read::Clean),
        content_step::rank(read) == content_step::rank(content_step::Read::Clean) ==> read is Clean,
{
}

proof fn admission_is_monotone(small: u64, large: u64)
    requires small <= large,
    ensures
        read_files_step::within_memory(small) <= read_files_step::within_memory(large),
        read_files_step::within_memory(large) <= large,
{
}

proof fn a_kept_fork_answers_the_request(asked: Option<u128>, kept: Option<u128>, other: Option<u128>)
    requires
        record_step::agrees(asked, kept),
        record_step::agrees(asked, other),
        kept != other,
    ensures asked is None,
{
}

fn admission_round_trip(bytes: usize) {
    let reported = read_files_step::reported_bytes(bytes);
    let admitted = read_files_step::admitted_bytes(reported);
    assert(admitted == bytes);
}

fn restricted_reader_learns_nothing(unrestricted: bool, enabled: bool) {
    let observes = read_files_step::observes(unrestricted, enabled);
    let filters = read_files_step::filters_events(unrestricted);
    assert(!(observes && filters));
}

fn lost_writer_is_told_once(reply: Result<u64, u8>, no_writer: bool) {
    if let Err(error) = reply {
        let head = handle_step::seat_head::<u64, u8>(Err(error), no_writer);
        let kept = handle_step::kept_refusal(error, no_writer);
        assert((head is Replayed) <==> (kept is None));
        assert(head matches handle_step::SeatHead::Refused(refused) ==> kept == Some(refused));
    }
}

/// The completed and deferred branches agree with the cache for a freshly examined name.
fn a_partial_search_never_caches_a_clean_answer(found: bool, judged: bool) {
    let open = content_step::leave_open(found, judged);
    let read = if open { content_step::Read::Unread } else { content_step::verdict(found) };
    let cached = content_step::remembered(!open && !found, open, !open && found);
    assert(cached == Some(read));
    assert((read is Clean) <==> (judged && !found));
    assert((read is Holds) <==> found);
}

/// A whole-file search includes rows past the local erase bound, even if no subject named them.
fn whole_search_cannot_clear_an_unread_unnamed_row(before: bool, found: bool) {
    let owed = content_step::owes_reading(true, before, false);
    let open = content_step::leave_open(found, !owed);
    let answer = if open { content_step::Read::Unread } else { content_step::verdict(found) };
    assert(owed);
    assert(!(answer is Clean));
    assert((answer is Unread) <==> !found);
}

fn unread_candidates_require_the_ledger(versions: usize, unread: usize)
    requires unread > 0,
{
    let required = content_step::needs_ledger(versions, unread);
    assert(required);
}

fn an_unread_object_keeps_the_erase_open(holds: bool) {
    let read = content_step::verdict(holds);
    let whole = content_step::joined(read, content_step::Read::Unread);
    assert(!(whole is Clean));
    assert((whole is Holds) <==> holds);
}

fn only_a_bounded_search_stops_early(attached: bool, unnamed: Option<u64>) {
    let role = content_step::read_role(attached, unnamed);
    let units = content_step::searches_units(attached, unnamed);
    let bound = content_step::unit_bound(attached, unnamed);
    let whole = content_step::searched_whole(unnamed);
    let skipped = content_step::out_of_reach(units, false);
    assert(bound is Some ==> units && !whole && !attached);
    assert(units && bound is None ==> attached || whole);
    assert(skipped ==> bound is None && !whole);
    assert((role is Whole) <==> whole);
    assert((role is Below) <==> bound is Some);
    assert((role is Subjects) <==> skipped);
    assert(role matches content_step::ReadRole::Below(limit) ==> bound == Some(limit));
}

fn a_clean_attachment_cannot_cover_a_whole_history() {
    let local = content_step::read_role(true, None);
    let history = content_step::read_role(true, Some(u64::MAX));
    let owed = content_step::owes_reading(matches!(history, content_step::ReadRole::Whole), false, false);
    assert(local != history && owed);
}

fn own_write_is_read(basis: u64, same_write: bool, id: i64) {
    let own = sql_step::own_position(true, same_write, id);
    let cut = sql_step::read_cut(basis, own);
    assert(same_write && id >= 0 ==> cut >= id as u64);
    assert(!same_write ==> cut == basis);
}

fn a_kept_kind_is_known(ordered: bool, search: bool, vector: bool, spatial: bool) {
    let kind = sql_step::maintained(ordered, search, vector, spatial);
    let kept = sql_step::is_kept(kind);
    assert(kept <==> ordered || search || vector || spatial);
}

fn a_closed_placement_holds_no_pool(reply: Result<u64, u8>, closed: bool) {
    let failed = reply.is_err();
    let held = operations_step::held_placement(reply, closed);
    assert((held matches Ok(None)) <==> failed && closed);
}

fn answers_end_below_every_floor(raised: u64, in_force: u64, current: u64) {
    let near = record_step::first_kept(raised, in_force);
    let first = record_step::first_kept(near, current);
    assert(first <= raised && first <= in_force && first <= current);
}

fn a_cap_is_recorded_only_past_the_beginning(position: u64, time: i64) {
    let recorded = record_step::recorded_time(time);
    let cap = record_step::expected_cap(position, recorded);
    assert((cap is Some) <==> position > 0 && time != i64::MIN);
}

} // verus!
