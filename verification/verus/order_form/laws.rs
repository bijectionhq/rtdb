use vstd::prelude::*;

use crate::order_step::{archive_fault, audience, feed_fault, fired, ArchiveAsk, FeedAsk};

verus! {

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

}
