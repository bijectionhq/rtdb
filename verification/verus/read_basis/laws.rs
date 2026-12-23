use vstd::prelude::*;

use crate::read_step::{audit_admits, judge, may_leave, read_seat, PageCut, ReadAsks, ReadCut};

verus! {

/// A reader that did not ask for the speculative head never gets a page of it.
pub fn no_reader_gets_speculation_unasked(cut: ReadCut, page: PageCut)
    requires !(cut is Speculative), page.speculative is Some,
{
    let out = may_leave(cut, page);
    assert(!out);
}

/// A reader that asked for the speculative head is told which one it got, and gets no evidence that it is committed.
pub fn a_speculative_page_says_so(page: PageCut) {
    let out = may_leave(ReadCut::Speculative, page);
    assert(out ==> page.speculative == Some(page.position) && !page.proven);
}

/// No page lies below the cut that its read asks for.
pub fn no_page_lies_below_its_cut(position: u64, page: PageCut) {
    let at_least = may_leave(ReadCut::AtLeast(position), page);
    let exact = may_leave(ReadCut::Exact(position), page);
    assert(at_least || exact ==> page.position >= position);
    assert(exact ==> at_least);
}

/// An audited read answers with the evidence of a committed cut, and over no staged edit.
pub fn an_audit_is_of_committed_rows(cut: ReadCut, asks: ReadAsks)
    requires asks.audited,
{
    let out = judge(cut, asks);
    assert(out matches Ok(evidence) ==> evidence && !(cut is Speculative) && !asks.staged);
}

/// A speculative read promises no evidence, so nothing that the reader keeps from it looks durable.
pub fn a_speculative_read_promises_no_evidence(asks: ReadAsks) {
    let out = judge(ReadCut::Speculative, asks);
    assert(out matches Ok(evidence) ==> !evidence);
}

/// A sealed read and a live one refuse the same audits.
pub fn an_audit_never_covers_staged_rows(cut: ReadCut, asks: ReadAsks) {
    let sealed = audit_admits(asks.audited, asks.staged);
    let live = judge(cut, asks);
    assert(!sealed ==> live is Err);
}

/// Only the writer answers a speculative read, whatever else the read asks.
pub fn only_the_writer_answers_a_speculative_read(at_epoch: bool, writer_view: bool) {
    let out = read_seat(ReadCut::Speculative, at_epoch, writer_view);
    assert(out is Writer);
}

/// No replica answers a read of the head without a certificate of the writer.
pub fn a_head_read_is_never_bounded(at_epoch: bool, writer_view: bool) {
    let out = read_seat(ReadCut::Head, at_epoch, writer_view);
    assert(!(out is Bounded));
}

}
