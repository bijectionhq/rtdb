use vstd::prelude::*;

use crate::member_step::{admits_delegate, reads_at, DelegateActor, Seat};
use crate::member_step::{probe_basis, probe_results, probe_shape, read_live_point, read_probe_point, release_probe, write_probe_point};

verus! {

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
    suspended: bool, at_birth: bool, continues: bool, deadlines: bool,
) {
    let same = crate::family_step::same_family_cut(database, position, time, other, through, reading);
    let successor = crate::family_step::seal(same, direct, published, whole, suspended, at_birth, continues, deadlines);
    let child = crate::family_step::split_child(published, direct && same, !whole && matching_filter);
    assert((successor is Admit) == (published && whole && direct && same
        && !suspended && at_birth && (continues || !deadlines)));
    assert((successor is WrongParent) == (same && !(published && whole && direct)));
    assert((successor is ChildSuspended) == (published && whole && direct && same && suspended));
    if published && whole && direct && same && !suspended {
        assert((successor is ChildAdvanced) == !at_birth);
        assert((successor is OutstandingWork) == (at_birth && deadlines && !continues));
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

/// A delegation probes no member without the right.
pub(crate) fn no_member_is_probed_without_the_right(of_pool: bool, actor: DelegateActor) {
    let delegate = admits_delegate(of_pool, false, actor);
    assert(!delegate);
}

/// A call goes through one peer at most.
pub(crate) fn a_peer_sends_no_call_on() {
    let out = reads_at(Seat::AtPeer, true);
    assert(!out);
}

}
