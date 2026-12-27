// What a gate may conclude from the masking mark of an issuer whose publication is gone from the fence slot.
use crate::{drain_step::{Gates, HoldRecord, HoldRuling, ReadMark, SlotPart, drained, enters, gates, hold_over, leaves_slot, releases, settled}, join, join::mark_covers, register::Ruling, register_step::{MarkRegister, advancing, closing}};
use vstd::prelude::*;

verus! {

/// GATE-1: a gate that opened without seeing the erase at `published` in the mark never misses it later. Its member is
/// flagged with it, and no publisher can raise the mark to it any more.
fn an_opened_gate_misses_no_later_raise(held: &MarkRegister, published: u64, flagged: bool, after: Option<u64>, number: u64) {
    let read = ReadMark { erase: held.erase, closed: held.closed };
    if drained(read, published, flagged) && !join::reaches(held.erase, Some(published)) {
        assert(flagged);
        let late = advancing(Some(held), published, after, number);
        assert(late is Refuse);
    }
}

/// GATE-2: while the mark is open and has not reached the erase, the gate waits, whatever is on record and although the
/// instance is gone.
fn an_open_mark_keeps_the_gate_closed(held: &MarkRegister, published: u64, flagged: bool)
    requires !held.closed, !mark_covers(held.erase, Some(published)),
{
    let over = drained(ReadMark { erase: held.erase, closed: held.closed }, published, flagged);
    assert(!over);
}

/// GATE-3: the close by itself opens a gate for nothing but the erases that the mark had reached before.
fn a_close_alone_opens_no_gate(held: &MarkRegister, published: u64) {
    if let Ruling::Write(closed) = closing(Some(held)) {
        let over = drained(ReadMark { erase: closed.erase, closed: closed.closed }, published, false);
        assert(over == mark_covers(held.erase, Some(published)));
    }
}

/// GATE-4: whatever a gate stops to wait for is on the issuer's record, and could have left the slot. Under an open mark
/// neither happens.
fn no_hold_ends_before_it_is_on_record(closed: bool, hold: HoldRecord) {
    let (over, leaves) = (hold_over(closed, hold), leaves_slot(closed, hold));
    if over { assert(leaves); }
    if !closed || !hold.handed { assert(!over && !leaves); }
}

/// GATE-5: a hold that a caller may have been told of gates until the retention authority decided, in the slot or out of it.
fn a_hold_that_somebody_was_told_of_waits_for_the_authority(closed: bool, hold: HoldRecord)
    requires hold.told, !hold.decided,
{
    let over = hold_over(closed, hold);
    assert(!over);
}

/// GATE-6: once a hold is on record it no longer keeps the slot, and a decision, or an End after which nobody was told, ends it.
fn a_decision_or_a_clean_end_frees_the_family(hold: HoldRecord)
    requires hold.handed, hold.decided || !hold.told,
{
    let (over, leaves) = (hold_over(true, hold), leaves_slot(true, hold));
    assert(over && leaves);
}

/// GATE-7: from the loss to the decision, a hold that a caller was told of, or may have been told of, gates its units, also
/// where its erase was committed and lost with the log. Where nobody knows the units it gates every one.
fn a_told_hold_gates_from_the_loss_to_the_decision(drained: bool, hold: HoldRecord, named: bool)
    requires hold.told, !hold.decided,
{
    let gated = gates(drained, Some(hold), named);
    assert(!(gated is Nothing));
    assert(!named ==> gated is Everything);
}

/// GATE-8: a loss does not gate for ever. An instance of a plain erase ends with the wait for its publication, and one of a hold
/// with the decision too. Meanwhile a hold whose units are known stops no other write.
fn a_drained_instance_gates_no_more_than_its_hold(hold: Option<HoldRecord>)
    requires hold matches Some(hold) ==> hold.handed,
{
    let gated = gates(true, hold, true);
    assert(!(gated is Everything));
    assert((hold matches Some(hold) ==> hold.decided) ==> gated is Nothing);
}

/// GATE-9: a hold that a caller may have been told of stops to gate only by a decision of the retention authority that no later hold makes
/// out of date, or because its database never took a write. Nothing that a pass concludes from anything else releases it.
fn a_told_hold_is_released_only_by_a_current_decision(drained: bool, hold: HoldRecord, ruling: HoldRuling, named: bool)
    requires hold.told, !hold.decided,
{
    let after = HoldRecord { decided: releases(ruling), ..hold };
    let gated = gates(drained, Some(after), named);
    assert(gated is Nothing ==> ruling is NeverOpened || ruling == (HoldRuling::Decided { current: true }));
}

/// GATE-10: no hold is placed after the closing, so none is told as placed. That holds however late the writer wakes, whatever
/// stayed in the slot, and after any later settlement.
fn no_hold_is_placed_after_the_closing(part: SlotPart, stays: bool, again: bool) {
    let closed = settled(part, stays);
    let late = enters(closed);
    assert(late is None);
    let later = enters(settled(closed, again));
    assert(later is None);
}

/// GATE-11: a hold that was placed before the closing is there for the settlement. It leaves only where that one lets it go.
fn a_hold_placed_before_the_closing_is_seen(part: SlotPart, stays: bool) {
    if let Some(placed) = enters(part) {
        let after = settled(placed, stays);
        assert(placed.stands && after.stands == stays);
    }
}

}
