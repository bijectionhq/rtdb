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

/// FENCE-MARKS-4: precisely the repeats that already began keep the mark.
fn began_iff_kept(held: Option<Mark>, rebuild: u128) {
    let seen = began(held, rebuild);
    let ruling = marking(held, rebuild);
    assert(seen <==> ruling is Keep);
}

/// FENCE-MARKS-5: a readable mark needs no report precisely when it admits use.
fn reported_iff_blocked(held: Option<Mark>) {
    let active = open_rebuild(held);
    let allowed = usable(held);
    assert(allowed <==> active is None);
}

/// FENCE-MARKS-6: confirmation implies that a retry of the offer keeps the published mark.
fn confirmed_repeats_keep_the_mark(published: u128, rebuild: u128, same_lineage: bool) {
    let confirmed = confirms_publication(published, rebuild, same_lineage);
    let ruling = marking(Some(Mark::Published(published)), rebuild);
    assert(confirmed <==> same_lineage && ruling is Keep);
}

}
