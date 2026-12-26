use vstd::prelude::*;

use crate::order_step::{
    archive_fault, armed_fault, audience, cursor_fault, feed_fault, fired, pin_order, redemption_fault, replay_fault, ArchiveAsk, ArmedAsk, FeedAsk, ReplayEnd, SealBytes,
};

verus! {

/// A reservation cannot be moved to its child, even if the exact timed cut is replayed.
pub(crate) fn reservation_stays_at_parent(
    asked: &[u8; 16], parent: &[u8], child: &[u8; 16], position: u64, timed: bool,
) {
    let bound = crate::order_step::reservation_pair(asked, parent, child);
    let exact = crate::order_step::ends_a_parent(position, timed);
    let moved = crate::order_step::reservation_pair(child, parent, asked);
    assert(bound && exact ==> parent@.len() == 16 && position > 0 && timed && !moved);
}

/// A feed that opens never both reads under a pin that stands and makes its own cursor one.
pub(crate) fn an_open_feed_has_one_pin(ask: FeedAsk) {
    let fault = feed_fault(ask);
    assert(fault is None ==> !(ask.pinned && ask.enrolls));
}

/// A reader that holds nothing starts at a whole commit, so no part of one is left out unseen.
pub(crate) fn who_holds_nothing_starts_whole(ask: FeedAsk)
    requires ask.holds_nothing, ask.within,
{
    let fault = feed_fault(ask);
    assert(fault is Some);
}

/// An archive of one owner is read by no writer epoch, since it spans the epochs.
pub(crate) fn an_owner_archive_names_no_epoch(ask: ArchiveAsk)
    requires ask.of_owner, ask.at_epoch,
{
    let fault = archive_fault(ask);
    assert(fault is Some);
}

/// A page of fired deadlines that names two selections, or none, lists nothing.
pub(crate) fn a_fired_page_names_one_selection(table: bool, prefix: bool, one_per_database: bool, narrowed: bool)
    requires table && prefix || table && one_per_database || prefix && one_per_database || !table && !prefix && !one_per_database,
{
    let out = fired(table, prefix, one_per_database, narrowed);
    assert(out is Unformed);
}

/// A fork gets a new audience only with the consent to it.
pub(crate) fn no_audience_is_new_without_consent(inherited: bool, fresh: bool) {
    let out = audience(inherited, fresh, false);
    assert(!(out is Fresh));
}

/// The contributors of a count are told only to a read that records its answers.
pub(crate) fn no_count_is_redeemed_unrecorded(queries: usize, exact: bool) {
    let out = redemption_fault(true, queries, exact, false);
    assert(out is Some);
}

/// A head beside a broken seal does not excuse the seal.
pub(crate) fn a_head_excuses_no_broken_seal(sent: SealBytes, whole: usize)
    requires sent.genesis == 0,
{
    let out = cursor_fault(true, Some(sent), whole);
    assert(out is Some);
}

/// A purpose that no deadline can have never lists all of them.
pub(crate) fn no_unknown_purpose_lists_every_one(prefix: usize, from: i64, through: i64) {
    let out = armed_fault(ArmedAsk { purpose: Some(false), prefix, from, through });
    assert(out is Some);
}

/// No pin is recorded that never ends.
pub(crate) fn no_pin_is_recorded_without_an_end(classed: bool, settles: bool, bound: bool) {
    let out = pin_order(false, classed, settles, bound);
    assert(!(out is Record));
}

/// A replay never ends at the horizon of another cell or interval.
pub(crate) fn no_replay_ends_elsewhere(after: ReplayEnd, through: ReplayEnd)
    requires !through.of_cell || !through.of_interval,
{
    let fault = replay_fault(after, through);
    assert(fault is Some);
}

}
