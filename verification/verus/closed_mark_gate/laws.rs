// What a gate may conclude from the masking mark of an issuer whose publication is gone from the fence slot.
use crate::{drain_step::{ReadMark, drained}, join, join::mark_covers, register::Ruling, register_step::{MarkRegister, advancing, closing}};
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

}
