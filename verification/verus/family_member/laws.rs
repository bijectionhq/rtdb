use vstd::prelude::*;

use crate::member_step::{admits_client, admits_delegate, cursor_fits, reads_at, stands, work, ClientClaim, DelegateActor, Seat};
use crate::member_reply::{answers, completes, page_budget, routed, rows_left, Reply};
use crate::member_step::{probe_basis, probe_results, probe_shape, read_live_point, read_probe_point, release_probe, write_probe_point};

verus! {

/// Every captured ceiling spends a visit. Spending the last visit cannot start a scan.
fn no_scan_on_the_last_intake(members: usize, taken: usize, rows: u32)
    requires taken < members,
{
    let first = crate::member_step::visit(members, taken, 0, 1, rows);
    assert(first is Intake);
    if let crate::member_step::Visit::Intake { slot, next, left } = first {
        assert(slot == taken && next == taken + 1);
        let more = crate::member_step::visit(members, next, 0, left, rows);
        assert(more is Stop);
        let done = completes(next == members, left, rows);
        assert(!done);
    }
}

fn scan_preserves_the_active_member(members: usize, taken: usize, current: usize, visits: u32, rows: u32) {
    let step = crate::member_step::visit(members, taken, current, visits, rows);
    if let crate::member_step::Visit::Scan { slot, left } = step {
        assert(taken == members && slot == current && slot < members && left < visits && rows > 0);
    }
}

/// Each increasing edge preserves both prefix predicates used by the directory.
fn intake_and_trim_are_prefixes(earlier: u64, first: u64, later: u64, second: u64, intake: u64, floor: u64) {
    if crate::family_step::increasing_heads(earlier, first, later, second) {
        let old_visible = crate::family_step::visible_turn(earlier, intake);
        let new_visible = crate::family_step::visible_turn(later, intake);
        let old_expired = crate::family_step::retired_head(first, floor);
        let new_expired = crate::family_step::retired_head(second, floor);
        assert(new_visible ==> old_visible);
        assert(new_expired ==> old_expired);
        assert((old_visible && !new_visible && !old_expired) ==
            (earlier <= intake && intake < later && floor <= first));
    }
}

/// Retirement itself advances one tick even if a later hold delays erasure.
fn held_retirement(last: i64, nanos: u128, cap: u64) {
    let hold = crate::family_step::terminal_hold(last, nanos, cap);
    if let Some(dropped) = crate::family_step::drop_tick(last) {
        if let crate::family_step::TerminalHold::Until(until) = hold {
            let readable = crate::family_step::terminal_held(Some(until), last);
            let expired = crate::family_step::terminal_held(Some(until), until);
            assert(readable == (nanos / 1000 > 0));
            assert(!expired);
            let start = crate::family_step::retirement_base(dropped, Some(until));
            assert(start > last && start >= until);
            assert((start == dropped) == (nanos / 1000 <= 1));
        }
    }
}

fn retirement_invalidates_the_prior_cursor(prior: u64, retired: u64, live: u64, epoch: u64)
    requires prior <= retired, live > 0,
{
    if crate::family_step::roster_fits(retired, live, epoch) {
        let next = crate::family_step::next_revision(prior, epoch);
        if let Some(revision) = next {
            let fits = crate::family_step::roster_fits(retired + 1, live - 1, epoch);
            assert(fits);
            let cursor = crate::family_step::resume_scan(true, prior, revision, epoch, epoch, 0, false);
            assert(cursor is Retired);
        } else {
            assert(false);
        }
    }
}

/// An observation of a child cannot be followed by the birth of its ancestor.
fn no_backwards_ancestry(born: u64, epoch: u64, observed: u64, ancestor: u64) {
    let birth = crate::family_step::birth_slot(born, epoch, true);
    let head = crate::family_step::observed_at(born, observed, epoch);
    let edge = crate::family_step::live_ancestor(true, ancestor, born, true);
    if birth && head && edge {
        let back = crate::family_step::live_ancestor(true, born, ancestor, true);
        assert(!back && observed > 0 && ancestor < observed && observed <= epoch);
    }
}

fn sealing_needs_the_entire_cut(
    database: u128, position: u64, time: Option<i64>,
    other: u128, through: u64, reading: Option<i64>, direct: bool, published: bool, whole: bool, matching_filter: bool,
    suspended: bool, at_birth: bool, continues: bool, ordinary: bool, keyed: bool,
) {
    let same = crate::family_step::same_family_cut(database, position, time, other, through, reading);
    let successor = crate::family_step::seal(same, direct, published, whole, suspended, at_birth, continues, ordinary, keyed);
    let child = crate::family_step::split_child(published, direct && same, !whole && matching_filter);
    assert((successor is Admit) == (published && whole && direct && same
        && !suspended && at_birth && !keyed && (continues || !ordinary)));
    assert((successor is WrongParent) == (same && !(published && whole && direct)));
    assert((successor is ChildSuspended) == (published && whole && direct && same && suspended));
    if published && whole && direct && same && !suspended {
        assert((successor is ChildAdvanced) == !at_birth);
        assert((successor is OutstandingWork) == (at_birth && (keyed || (ordinary && !continues))));
    }
    assert((child is Admit) == (published && !whole && matching_filter && direct && same));
    assert(!((successor is Admit) && (child is Admit)));
    assert((successor is HeadMoved) == (database != other || position != through || time != reading));
    assert((child is WrongCut) == (published && (!direct || database != other || position != through || time != reading)));
}

/// One child is possible only for an attached replacement at an explicit inherited cut.
fn one_child_needs_a_source(
    explicit_source: bool, closing: u64, closing_timed: bool, source: u64, source_timed: bool,
    inherited: bool, own: bool, reserved: bool, at_source: bool, same_filter: bool,
) {
    let shape = crate::family_step::split_shape(explicit_source, 1, closing, closing_timed, source, source_timed);
    let lineage = crate::family_step::split_lineage(inherited, own, source, closing);
    let child = crate::family_step::split_child(reserved, at_source, same_filter);
    assert((shape && lineage && child is Admit) == (
        explicit_source && closing > 0 && closing_timed && source > 0 && source_timed
        && inherited && (!own || source <= closing) && reserved && at_source && same_filter
    ));
}

/// After a completed member returns hits, the roster can finish the page only with both grants left.
fn a_hit_spends_a_visit_before_completion(visits: u32, rows: u32, scanned: u32, hits: usize, drained: bool)
    requires hits > 0, scanned <= rows,
{
    let step = crate::family_step::after_visit(visits, hits, false);
    if let Some(left) = rows_left(rows, scanned) {
        match step {
            crate::family_step::ScanStep::Resume => { assert(visits <= 1); },
            crate::family_step::ScanStep::Visit(_) => { assert(false); },
            crate::family_step::ScanStep::CheckRoster(remaining) => {
                let last = completes(drained, remaining, left);
                assert(remaining + 1 == visits);
                assert(last == (drained && visits > 1 && scanned < rows));
            },
        }
    } else {
        assert(false);
    }
}

/// A member continuation is admitted at the same intake even if the family's
/// epoch has advanced. A retirement invalidates it before another member is read.
fn resume_after_a_visit(
    visits: u32, hits: usize, born: u64, intake: u64, epoch: u64, issued: u64, revision: u64,
)
    requires 0 < born, born <= intake, intake <= epoch,
{
    let step = crate::family_step::after_visit(visits, hits, true);
    assert(step is Resume);
    let status = crate::family_step::resume_scan(true, issued, revision, intake, epoch, born, true);
    assert((status is Admit) == (issued == revision));
    assert((status is Retired) == (issued != revision));
}

/// Appending produces an edge admitted on reopen. A second edit of that
/// turn must replace its head, and the composed edge is still admitted.
fn successive_observations_reopen(epoch: u64, prior: u64, first: u64, second: u64, floor: u64) {
    if let Some(next) = crate::family_step::successor(epoch) {
        let edit = crate::family_step::head_edit(epoch, prior, next, first, floor);
        if let crate::family_step::HeadEdit::Append = edit {
            let edge = crate::family_step::increasing_heads(epoch, prior, next, first);
            assert(edge);
            let retired = crate::family_step::retired_head(first, floor);
            assert(!retired);
            if first < second {
                let again = crate::family_step::head_edit(next, first, next, second, floor);
                assert(again is Replace);
                let combined = crate::family_step::increasing_heads(epoch, prior, next, second);
                assert(combined);
            }
        }
    }
}

/// M59 over a parsed identity and its version field, for both live units and issuer marks.
pub(crate) fn point_round_trip<T>(identity: T, version: u64) -> (out: Option<(T, u64)>)
    ensures out == Some((identity, version)),
{
    let (id, field) = write_probe_point(identity, version);
    read_probe_point(Some(id), field)
}

/// Missing identities and absent versions have no canonical representation.
pub(crate) fn canonical_point<T>(identity: Option<T>, field: Option<u64>) {
    if let Some((id, at)) = read_probe_point(identity, field) {
        let written = write_probe_point(id, at);
        assert(identity == Some(written.0) && field == written.1);
    } else {
        assert(identity is None || field is None);
    }
}

/// M59 after parsing a dated unit. Only the exact requested incarnation reopens under a live grant.
pub(crate) fn live_point_round_trip<T>(identity: T, version: u64, same: bool, live: Option<bool>) {
    let (id, field) = write_probe_point(identity, version);
    if let Some((sent, issued)) = release_probe(live, (id, field)) {
        let opened = read_live_point(Some((sent, same)), issued);
        assert(live == Some(true));
        assert(opened == if same { Some((identity, version)) } else { None });
    } else {
        assert(live != Some(true));
    }
}

pub(crate) fn live_point_reencodes<T>(unit: Option<(T, bool)>, field: Option<u64>) {
    if let Some((id, at)) = read_live_point(unit, field) {
        let written = write_probe_point(id, at);
        assert(unit == Some((written.0, true)) && field == written.1);
    } else {
        assert(!(unit matches Some((_, true))) || field is None);
    }
}

/// An admitted batch cannot lose a binding to a short or long zip.
pub(crate) fn every_probe_answers<T>(digest: usize, asked: usize, results: Vec<T>) {
    if probe_shape(digest, asked) {
        if let Some(batch) = probe_results(results, asked) {
            assert(digest == 32 && asked > 0 && asked == batch@.len() && batch@ == results@);
        } else {
            assert(results@.len() != asked);
        }
    }
}

/// A change in the version of an issuer cannot be hidden behind one shared mark.
pub(crate) fn shared_mark(first: u64, next: u64) {
    let start = probe_basis(None, first);
    assert(start == Some(first));
    if let Some(previous) = start {
        let merged = probe_basis(Some(previous == next), next);
        assert(merged == if first == next { Some(first) } else { None });
    }
}

/// M59 covers both phase tags in every context and rejects every different context.
pub(crate) fn phases_round_trip(value: crate::member_step::Phase, context: [u8; 32], asked: [u8; 32]) {
    let tag = crate::member_step::phase_tag(value);
    let read = crate::member_step::phase(context, context, tag);
    let routed = crate::member_step::phase(context, asked, tag);
    assert(read == Some(value));
    assert(routed == if context == asked { Some(value) } else { None });
}

/// M59 in the other direction. No alternative tag decodes to the same phase.
pub(crate) fn canonical_phase(stated: [u8; 32], context: [u8; 32], tag: u8) {
    if let Some(value) = crate::member_step::phase(stated, context, tag) {
        let written = crate::member_step::phase_tag(value);
        assert(written == tag && stated == context);
    }
}

/// M59 for the actual context and phase bytes, with an arbitrary roster or member payload.
pub(crate) fn phase_frame_round_trip(value: crate::member_step::Phase, context: [u8; 32], payload: &[u8])
    requires 33 + payload@.len() <= usize::MAX,
{
    let prefix = crate::member_step::write_phase(&context, value);
    let mut wire = Vec::<u8>::new();
    wire.extend_from_slice(&prefix);
    wire.extend_from_slice(payload);
    assert(wire@.subrange(0, 32) =~= prefix@.subrange(0, 32));
    assert(wire@.subrange(33, wire@.len() as int) =~= payload@);
    match crate::member_step::read_phase(wire.as_slice(), context) {
        Some((opened, rest)) => {
            assert(opened == value);
            assert(rest@ == payload@);
        },
        None => assert(false),
    }
}

/// Rewriting any accepted prefix and appending its untouched suffix reproduces every byte.
pub(crate) fn canonical_phase_frame(wire: &[u8], context: [u8; 32]) {
    if let Some((opened, payload)) = crate::member_step::read_phase(wire, context) {
        let prefix = crate::member_step::write_phase(&context, opened);
        assert(prefix@[32] == wire@[32]);
        assert(prefix@ =~= wire@.subrange(0, 33)) by {
            assert forall|i: int| 0 <= i < 33 implies #[trigger] prefix@[i] == wire@[i] by {
                if i < 32 {
                    assert(prefix@.subrange(0, 32)[i] == wire@.subrange(0, 32)[i]);
                }
            }
        }
        assert(prefix@ + payload@ =~= wire@);
    }
}

/// M59 for the three canonical header fields together with the position boundary.
pub(crate) fn cursor_header_round_trip(members: usize, most: usize, intaken: usize, current: usize, tail: usize)
    requires 24 * members + tail <= usize::MAX,
{
    let written = crate::member_step::write_header(members, most, intaken, current, tail != 0);
    if let Some((count, taken, at)) = written {
        let width = 24 * members;
        let read = crate::member_step::read_header(count, most, taken, at, width + tail);
        assert(read == Some((width, intaken, current)));
    }
}

/// Every accepted split writes back exactly the field values that named it.
pub(crate) fn canonical_cursor_header(count: u32, most: usize, taken: u32, at: u32, bytes: usize) {
    let read = crate::member_step::read_header(count, most, taken, at, bytes);
    if let Some((span, intaken, current)) = read {
        let written = crate::member_step::write_header(count as usize, most, intaken, current, span < bytes);
        assert(written == Some((count, taken, at)));
    }
}

/// A member with a position left to read cannot be the last step of a scan.
pub(crate) fn member_position_keeps_its_slot<P>(members: usize, current: usize, position: P) {
    let step = crate::member_step::advance_member(members, current, Some(position));
    if let Some((at, carried)) = step {
        assert(at == current && at < members && carried == Some(position));
    }
}

/// Given the emitted coordinate count and position length, decoding splits at the original boundary.
pub(crate) fn coordinate_boundary(members: usize, most: usize, intaken: usize, current: usize, tail: usize)
    requires 24 * members + tail <= usize::MAX,
{
    if cursor_fits(members, most, intaken, current, tail != 0) {
        let width = 24 * members;
        let bytes = width + tail;
        let span = crate::member_step::coordinate_span(members, most, intaken, current, bytes);
        assert(span == Some(width));
        assert(bytes - width == tail);
    }
}

/// A request that nobody admitted reads a member only with a delegation.
pub(crate) fn an_unknown_caller_needs_a_delegation(routed: bool) {
    let out = stands(false, routed, false);
    assert(out is Nowhere);
}

/// Neither authority reads a member without the right.
pub(crate) fn no_member_is_read_without_the_right(claim: ClientClaim, of_pool: bool, actor: DelegateActor)
    requires !claim.holds_right,
{
    let client = admits_client(claim);
    let delegate = admits_delegate(of_pool, false, actor);
    assert(!client && !delegate);
}

/// A call goes through one peer at most.
pub(crate) fn a_peer_sends_no_call_on() {
    let out = reads_at(Seat::AtPeer, true);
    assert(!out);
}

/// The answer to an intake has neither hits nor a place to go on from.
pub(crate) fn an_intake_brings_no_hit(reply: Reply, scanned: u32, limit: usize) {
    let asked = work(None, 0, false, 1);
    assert(asked is Intake);
    if routed(reply, None, scanned, 0, limit) {
        assert(reply.hits == 0 && reply.next is End);
    }
}

/// A scan that answers goes on from another place than before, or it is at the end of the member.
pub(crate) fn a_scan_makes_progress(reply: Reply, ceiling: Option<u64>, limit: usize) {
    if answers(reply, ceiling, limit) {
        assert(reply.next is End || reply.next is Further);
    }
}

/// An admitted member spends every candidate, even if none was returned.
/// A page spending its whole grant cannot announce termination.
pub(crate) fn every_candidate_is_charged(reply: Reply, requested: u32, cap: u32, scanned: u32, limit: usize, visits: u32) {
    let rows = page_budget(requested, cap);
    if routed(reply, Some(reply.ceiling), scanned, rows, limit) {
        let left = rows_left(rows, scanned);
        assert(left is Some);
        if let Some(remaining) = left {
            assert(reply.hits <= scanned);
            assert(remaining + scanned <= requested);
            assert(remaining + scanned <= cap);
            if scanned == rows {
                let last = completes(true, visits, remaining);
                assert(!last);
            }
        }
    }
}

/// A cursor that still takes members in scans none of them, so the page that it gives is not the last.
pub(crate) fn no_page_is_last_before_every_intake(members: usize, most: usize, intaken: usize, current: usize, visits: u32, rows: u32)
    requires intaken < members,
{
    if cursor_fits(members, most, intaken, current, false) {
        let last = completes(current == members, visits, rows);
        assert(!last);
    }
}

}
