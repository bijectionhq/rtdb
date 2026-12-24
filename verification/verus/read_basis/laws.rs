use vstd::prelude::*;

use crate::read_step::{judge, may_leave, read_path, read_seat, relayed_cut, PageCut, ReadAsks, ReadCut, ReadPath, ReadSeat};

verus! {

/// A reader that did not ask for the speculative head never gets a page of it.
pub(crate) fn no_reader_gets_speculation_unasked(cut: ReadCut, page: PageCut)
    requires !(cut is Speculative), page.speculative is Some,
{
    let out = may_leave(cut, page);
    assert(!out);
}

/// A reader that asked for the speculative head is told which one it got, and gets no evidence that it is committed.
pub(crate) fn a_speculative_page_says_so(page: PageCut) {
    let out = may_leave(ReadCut::Speculative, page);
    assert(out ==> page.speculative == Some(page.position) && !page.proven);
}

/// No page lies below the cut that its read asks for.
pub(crate) fn no_page_lies_below_its_cut(position: u64, page: PageCut) {
    let at_least = may_leave(ReadCut::AtLeast(position), page);
    let exact = may_leave(ReadCut::Exact(position), page);
    assert(at_least || exact ==> page.position >= position);
    assert(exact ==> at_least);
}

/// A speculative read promises no evidence, so nothing that the reader keeps from it looks durable.
pub(crate) fn a_speculative_read_promises_no_evidence(asks: ReadAsks) {
    let out = judge(ReadCut::Speculative, asks);
    assert(out matches Ok(evidence) ==> !evidence);
}

/// A read whose caller presents nothing gets the evidence of its cut only if it asks for it, so an old cut whose frame is gone
/// refuses it for nothing that it did not want.
pub(crate) fn an_unwitnessed_read_gets_only_the_evidence_it_asks_for(cut: ReadCut, asks: ReadAsks)
    requires asks.unwitnessed,
{
    let out = judge(cut, asks);
    assert(out matches Ok(evidence) ==> evidence == asks.cut_evidence);
}

/// Every other read at a named position gets the evidence of its cut, asked for or not.
pub(crate) fn a_read_at_a_named_position_gets_its_evidence(position: u64, asks: ReadAsks)
    requires !asks.unwitnessed,
{
    let out = judge(ReadCut::Exact(position), asks);
    assert(out matches Ok(evidence) ==> evidence);
}

/// Only the writer answers a speculative read, whatever else the read asks.
pub(crate) fn only_the_writer_answers_a_speculative_read(at_epoch: bool, writer_view: bool) {
    let out = read_seat(ReadCut::Speculative, at_epoch, writer_view);
    assert(out is Writer);
}

/// No replica answers a read of the head without a certificate of the writer.
pub(crate) fn a_head_read_is_never_bounded(at_epoch: bool, writer_view: bool) {
    let out = read_seat(ReadCut::Head, at_epoch, writer_view);
    assert(!(out is Bounded));
}

/// No certificate that comes with a speculative read moves it away from the writer.
pub(crate) fn a_certificate_never_moves_a_speculative_read(at_epoch: bool, writer_view: bool, index: Option<u64>, relayed: bool) {
    let seat = read_seat(ReadCut::Speculative, at_epoch, writer_view);
    let out = read_path(seat, index, relayed);
    assert(out is Writer);
}

/// A read that a peer relayed asks for no follower, so two nodes never send one read to and fro.
pub(crate) fn a_relayed_read_asks_for_no_follower(seat: ReadSeat, index: Option<u64>) {
    let out = read_path(seat, index, true);
    assert(!(out is Follower));
}

/// A read runs under a certificate only if one came with it.
pub(crate) fn no_certificate_is_made_up(seat: ReadSeat, relayed: bool) {
    let out = read_path(seat, None::<u64>, relayed);
    assert(!(out is Certified));
}

/// A read of the head that ran at a peer shows every commit that the writer certified for it, and no page of a peer shows a
/// speculative head to a reader that did not ask for one.
pub(crate) fn a_peer_never_shows_less_than_the_certificate(cut: ReadCut, position: u64, page: PageCut)
    requires cut is Head,
{
    let asked = relayed_cut(cut, Some(position));
    let out = may_leave(asked, page);
    assert(out ==> page.position >= position && page.speculative is None);
}

/// A certificate never lets a page leave that the read itself refuses.
pub(crate) fn a_certificate_only_narrows(cut: ReadCut, certified: Option<u64>, page: PageCut) {
    let asked = relayed_cut(cut, certified);
    let relayed = may_leave(asked, page);
    let own = may_leave(cut, page);
    assert(relayed ==> own);
}

}
