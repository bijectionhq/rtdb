use vstd::prelude::*;

use crate::call_step::{carried, enters_scoped, leaves, page_witness, reads_parked, sweeps_on, Carried, Leaves, ReplyKind, Sweep, Values};

verus! {

/// A client that is no peer of the pool has no certificate that is believed.
pub(crate) fn only_a_peer_certifies(certificates: Values, covers: Values, takes: bool, asks_cover: bool) {
    let out = carried(false, certificates, covers, takes, asks_cover);
    assert(!(out is Certificate));
}

/// A signed cut goes with one certificate, for a read that asked for it.
pub(crate) fn a_signed_cut_was_asked_for(relayed: bool, certificates: Values, covers: Values, takes: bool) {
    let out = carried(relayed, certificates, covers, takes, false);
    assert(out is Certificate ==> !out->signed);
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

/// A cursor of an earlier writer epoch starts the sweep anew.
pub(crate) fn a_sweep_does_not_outlive_its_epoch(sealed: Sweep, now: Sweep)
    requires sealed.writer_epoch != now.writer_epoch || sealed.owner_epoch != now.owner_epoch,
{
    let out = sweeps_on(true, sealed, now);
    assert(!out);
}

}
