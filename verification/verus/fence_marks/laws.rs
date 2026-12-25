// The lineage of a fence under switches and rebuilds.
use crate::{mark_step::*, register::Ruling};
use vstd::prelude::*;

verus! {

/// FENCE-MARKS-1: a ledger that a switch left never issues again, whoever asks.
fn a_sealed_ledger_never_returns(operator: bool) {
    let out = swapping(Proposed::SealedLedger, operator);
    assert(out is Refused);
}

/// FENCE-MARKS-2: two rebuilds never drain one lineage at the same time.
fn one_rebuild_drains(active: u128, other: u128)
    requires active != other,
{
    let ruling = marking(Some(Mark::Draining(active)), other);
    assert(ruling is Refuse);
}

/// FENCE-MARKS-3: a repeated rebuild that was published does not drain the lineage again.
fn a_published_rebuild_is_over(rebuild: u128) {
    let ruling = marking(Some(Mark::Published(rebuild)), rebuild);
    assert(ruling is Keep);
    let open = usable(Some(Mark::Published(rebuild)));
    assert(open);
}

}
