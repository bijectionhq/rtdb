//! Composition across request, publication, receipt, row, append and due decisions.

use crate::{append_step, due_step, publication_step, receipts_step, request_step, rows_step};
use vstd::prelude::*;

verus! {

fn a_reusable_absence_has_a_bounded_scan_but_no_new_guard_basis(
    since: u64, through: u64, head: u64, eligible: bool, defined: bool, restored: bool,
)
    requires since <= through,
{
    if rows_step::absence_prefix(through, head, eligible, defined, restored) {
        let scan = rows_step::prefix_span(since, through, head, eligible);
        assert(scan == Some((since, through)) && through <= head && defined && !restored);
    }
}

proof fn scoped_publication_needs_home(home: bool, unique: bool, owner: u32, home_owner: u32, erase: u64)
    requires
        home == (owner == home_owner),
        unique,
        publication_step::scope_allows(home, unique),
    ensures
        due_step::home_scope(owner, home_owner, erase) <==> erase == 0,
{
}

proof fn consumed_stock_stays_blocked(intent: bool, refused: bool, expired: bool)
    requires receipts_step::consumes(intent, refused),
    ensures
        intent && !refused,
        !(receipts_step::blocking(expired) is Release),
        (receipts_step::blocking(expired) is Expired) <==> expired,
{
}

proof fn larger_groups_keep_offload(parallel: bool, small: usize, large: usize)
    requires small <= large, append_step::can_offload(parallel, small),
    ensures append_step::can_offload(parallel, large), small > 0,
{
}

proof fn committed_suffix_monotone(at: u64, head: u64, later: u64, since: u64)
    requires rows_step::committed(at, head), head <= later, since < at,
    ensures rows_step::committed(at, later), since < head,
{
}

proof fn admission_includes_both_components(encoded: usize, extra: usize)
    ensures
        request_step::charge(encoded, extra) >= encoded,
        request_step::charge(encoded, extra) >= extra,
{
}

fn request_round_trip(second: bool, first: i32, other: i32)
    requires first != other,
{
    let code = request_step::wire_choice(second, first, other);
    let restored = request_step::read_choice(code, first, other);
    assert(restored == Some(second));
}

fn publication_retention(intent: bool, manifest: bool, refused: bool, expired: bool) {
    let valid = request_step::valid_publication(intent, manifest);
    let consumed = receipts_step::consumed(intent, refused);
    let held = receipts_step::consumed_body(expired, consumed);
    let outcome = receipts_step::abandon(held);
    assert((outcome is Release) <==> !consumed);
    assert(valid && !(outcome is Release) ==> manifest && !refused);
}

fn row_suffix(at: u64, head: u64, since: u64, place: usize, id: usize) {
    let valid = rows_step::change_valid(at, head, place, id);
    let address = rows_step::row_address_valid(place, id);
    let selected = rows_step::in_suffix(at, since);
    assert(valid && selected ==> address && since < at <= head);
}

fn sealed_tail(at: u64, last: u64, captured: u64, parallel: bool, count: usize) {
    let matches_write = append_step::capture_matches(captured, at);
    let tail = append_step::tail_frame(at, last);
    let offload = append_step::offload(parallel, count);
    let empty = append_step::empty_group(count);
    let seal = due_step::seal_position(tail, at);
    let cover = due_step::cover(seal);
    assert(matches_write && tail ==> seal == Some(captured) && captured == last);
    assert(cover <==> !tail);
    assert(offload ==> !empty && parallel);
}

fn follow_up_owner(issuer: u64, reader: u64, rewrite: bool) {
    let (database, peer) = due_step::follow_up_pair(issuer, reader, rewrite);
    let owner = due_step::issuer(database, if rewrite { Some(peer) } else { None });
    assert(owner == issuer);
}

fn redaction_is_occupied(position: u64) {
    let row = receipts_step::Row::<u64>::Redacted(position);
    let occupied = receipts_step::occupied::<_, ()>(Ok(Some(&row)));
    let body = receipts_step::disclose(row);
    let original = receipts_step::selected_body(Some(body));
    assert(occupied == Ok(true));
    assert(original == Err(receipts_step::Denial::Unverifiable(position)));
}

} // verus!
