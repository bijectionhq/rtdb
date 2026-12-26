use vstd::prelude::*;

use crate::{call_step::PageWitness, globals_step as globals};
use crate::call_step::{carried, enters_scoped, leaves, page_witness, reads_parked, sweeps_on, Carried, Leaves, ReplyKind, Sweep, Values};

verus! {

pub(crate) fn a_second_page_needs_another_view<V>(view: V, hi: i64) {
    let first = crate::call_step::read_handoff(Some(view), ReplyKind::Page);
    let ceiling = crate::call_step::opening_ceiling(true, Some(hi));
    let next = crate::call_step::read_handoff::<V>(None, ReplyKind::Page);
    assert(first == crate::call_step::Handoff::Grant(view));
    assert(ceiling == crate::call_step::Ceiling::Announced(hi));
    assert(next is Fault);
}

pub(crate) fn a_continuation_does_not_discount_the_query(whole: usize, resumed: usize) {
    let combined = crate::call_step::read_charge(whole, resumed);
    if let Some(total) = combined {
        let query = crate::call_step::read_charge(whole - resumed, 0);
        assert(query is Some);
        assert(total == query->0 + 4 * resumed);
        assert(total >= 4 * whole);
    }
}

pub(crate) fn no_family_without_a_router<T>(service: T) {
    let selected = crate::call_step::family_service(Some((service, false)));
    assert(selected is None);
}

pub(crate) fn a_second_window_retains_custody<C>(custody: C, same_clock: bool) {
    let decision = crate::call_step::window(same_clock, Some(custody));
    assert(!same_clock ==> decision is Foreign);
    assert(same_clock ==> decision == crate::call_step::Window::Intersect(custody));
}

pub(crate) fn a_routed_page_preserves_the_cutoff<C>(cutoff: C) {
    let bounded = crate::call_step::page_route(true, Some(cutoff));
    let unbounded = crate::call_step::page_route::<C>(true, None);
    assert(bounded == crate::call_step::PageRoute::Routed(cutoff));
    assert(unbounded is Missing);
}

pub(crate) fn recovery_requires_a_named_writer(database: bool, named: bool, epoch: u64, challenge: usize) {
    let out = crate::call_step::recovery_request(database, named, epoch, challenge);
    assert(out is Accept ==> database && named && epoch > 0 && challenge == 32);
    assert(!database ==> out is Database);
}

pub(crate) fn an_empty_label_never_wildcards_a_cursor(bound: usize, revision: usize) {
    let selector = crate::call_step::coverage_selector(true, 32, 0, bound);
    let resume = crate::call_step::coverage_resume(false, revision);
    assert(selector && !resume);
}

/// A member's own delivery and cutoff stay together on the way back to ingress.
pub(crate) fn routed_member_keeps_its_delivery<C, D>(cutoff: C, delivery: D) {
    let out = crate::call_step::family_witness(true, Some(cutoff), Some(delivery));
    assert(out == crate::call_step::FamilyWitness::Member(cutoff, delivery));
}

/// A direct reader receives no relay metadata even when the member supplied it.
pub(crate) fn direct_family_read_has_no_relay<C, D>(cutoff: Option<C>, delivery: Option<D>) {
    let out = crate::call_step::family_witness(false, cutoff, delivery);
    assert(out is Omit);
}

/// A client that is no peer of the pool has no certificate that is believed.
pub(crate) fn only_a_peer_certifies(certificates: Values, covers: Values, takes: bool, asks_cover: bool) {
    let out = carried(false, certificates, covers, takes, asks_cover);
    assert(!(out is Certificate));
}

/// A signed cut goes with one certificate, for a read that asked for it.
pub(crate) fn a_signed_cut_was_asked_for(relayed: bool, certificates: Values, covers: Values, takes: bool) {
    let out = carried(relayed, certificates, covers, takes, false);
    assert(out matches Carried::Certificate { signed, .. } ==> !signed);
}

/// No page leaves without the grant for its delivery.
pub(crate) fn a_page_leaves_under_its_grant(granted: bool) {
    let out = leaves(granted, ReplyKind::Page);
    assert(out is Granted <==> granted);
    assert(!(out is Plain));
}

/// A read that names a writer epoch is never answered from the parked head, which has no writer.
pub(crate) fn a_read_at_an_epoch_wants_its_writer(suspended: bool, head: bool, certified: bool) {
    let out = reads_parked(suspended, head, certified, true);
    assert(!out);
}

/// A request through another pool without the scope of an owner gets in nowhere.
pub(crate) fn another_pool_enters_by_scope_alone() {
    let out = enters_scoped(true, false);
    assert(!out);
}

/// A page that another node read is given to nobody without the witness that it came with, whoever asks.
pub(crate) fn a_relayed_page_has_a_witness(routed: bool) {
    let out = page_witness(true, false, routed);
    assert(out is Missing);
}

/// A peer page must be judged with the received witness. Only the next hop sees that same witness.
pub(crate) fn a_peer_page_cannot_substitute_a_witness<W>(arrived: Option<W>, routed: bool) {
    let sends = page_witness(true, arrived.is_some(), routed);
    let judged = globals::judging_witness(arrived, matches!(sends, PageWitness::Missing));
    assert(!(sends is Fresh));
    match judged {
        None => { assert(arrived is None && sends is Missing); },
        Some(witness) => {
            assert(arrived == Some(witness));
            let sent = globals::sent_witness(witness, matches!(sends, PageWitness::Arrived));
            assert(routed ==> sent == arrived);
            assert(!routed ==> sent is None);
        },
    }
}

/// Deduplication cannot bring an oversized request within the page limit.
pub(crate) fn subscription_checks_the_named_keys(named: usize, kept: usize, limit: usize) {
    let fits = crate::call_step::page_fits(named, limit);
    let distinct = globals::keys_are_distinct(named, kept);
    assert(fits && distinct <==> 0 < named <= limit && named == kept);
}

/// A full cursor at the first positive writer keeps the wake, including zero.
pub(crate) fn a_full_sweep_cursor_keeps_the_wake(wake: i64, bound: usize)
    requires wake >= 0,
{
    let request = crate::call_step::sweep_request(Some(wake), 1, bound, bound);
    assert(request == crate::call_step::SweepRequest::Due(wake));
}

/// M59 for the sweep cursor fields before protobuf serialization and authenticated sealing.
pub(crate) fn sweep_round_trip<I, A>(sweep: Sweep, incarnation: I, after: A) {
    let (at, life, writer, owner, epoch, due) = crate::call_step::write_sweep(sweep, incarnation, after);
    let opened = crate::call_step::read_sweep(at, life, writer, owner, epoch, due);
    assert(opened == Some((sweep, incarnation, after)));
    if let Some((sealed, _, _)) = opened {
        let resumes = sweeps_on(true, sealed, sweep);
        assert(resumes);
    }
}

pub(crate) fn sweep_reencodes<I, A>(
    after: Option<A>, incarnation: I, writer: u64, owner: u32, epoch: u64, due: i64,
) {
    let opened = crate::call_step::read_sweep(after, incarnation, writer, owner, epoch, due);
    if let Some((sweep, life, at)) = opened {
        let fields = crate::call_step::write_sweep(sweep, life, at);
        assert(fields == (after, incarnation, writer, owner, epoch, due));
    } else {
        assert(after is None);
    }
}

/// A cursor of an earlier writer epoch starts the sweep anew.
pub(crate) fn a_sweep_does_not_outlive_its_epoch(sealed: Sweep, now: Sweep)
    requires sealed.writer_epoch != now.writer_epoch || sealed.owner_epoch != now.owner_epoch,
{
    let out = sweeps_on(true, sealed, now);
    assert(!out);
}

/// At its deadline a call is over, and nothing is started for it.
pub(crate) fn nothing_starts_at_the_deadline(cancelled: bool) {
    let in_time = crate::call_step::time_left(Some(0));
    let out = crate::call_step::opening(cancelled, in_time);
    assert(!(out is Runs));
}

/// A lane that nobody knows never runs as an interactive call.
pub(crate) fn no_unknown_lane_is_interactive(values: Values)
    requires !(values is None),
{
    let out = crate::call_step::lane_named(values, false);
    assert(out is Refused);
}

}
