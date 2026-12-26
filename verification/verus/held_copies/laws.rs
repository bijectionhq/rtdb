// The copies of an erase are final or they go (spec/erasure.allium `HeldCopiesAreFinalOrGone`).
use crate::held_copies_step::{cut_short, final_later, fork_span, step, stored_span, HeldCopies, HeldCopiesStep};
use vstd::prelude::*;

verus! {

/// Replaying a checkpoint can neither overlap a previous preparation nor append behind an open one.
pub fn checkpoint_order(previous: u64, first: u64, end: u64, next: u64, copies: u64) {
    let writing = HeldCopies::Writing { copies };
    let finished = HeldCopies::Finished { copies };
    let pending = stored_span(Some(previous), first, writing, None);
    let after_pending = stored_span(None, next, writing, None);
    let closed = stored_span(Some(previous), first, finished, Some(end));
    let after_closed = stored_span(Some(end), next, writing, None);
    assert(pending == (previous < first));
    assert(!after_pending);
    assert((closed && after_closed) == (previous < first && first < end && end < next));
}

/// Cutting a checkpoint leaves each surviving span admissible, even at the first and last records.
/// A second cut at the same position keeps exactly that state.
pub fn fork_readback(through: Option<u64>, first: u64, state: HeldCopies, ended: Option<u64>, cut: u64) {
    if stored_span(through, first, state, ended) {
        let fork = fork_span(first, state, ended, cut);
        match fork {
            None => assert(first > cut),
            Some((kept, last)) => {
                let restored = stored_span(through, first, kept, last);
                let again = fork_span(first, kept, last, cut);
                assert(restored && again == fork);
                assert(last matches Some(end) ==> end <= cut);
                assert(last is None ==> kept == (HeldCopies::Removing { parts: 0 }));
            },
        }
    }
}

/// The closing record names exactly the copies that the records before it wrote.
pub fn the_closing_record_counts_every_copy_once(first: u64, second: u64, named: u64)
    requires first + second <= u64::MAX,
{
    let one = step(None, HeldCopiesStep::Written { copies: first });
    let two = step(one, HeldCopiesStep::Written { copies: second });
    let closed = step(two, HeldCopiesStep::Finished { copies: named });
    assert(closed is Some ==> named == first + second);
    assert(named == first + second ==> closed == Some(HeldCopies::Finished { copies: named }));
}

/// Once a removal began, no record closes the preparation or adds a copy to it.
pub fn a_removal_never_turns_back(parts: u64, copies: u64) {
    let from = Some(HeldCopies::Removing { parts });
    let closed = step(from, HeldCopiesStep::Finished { copies });
    let more = step(from, HeldCopiesStep::Written { copies });
    assert(closed is None && more is None);
}

/// A preparation ends once.
pub fn an_ended_preparation_takes_no_step(ended: HeldCopies, next: HeldCopiesStep)
    requires !ended.stands_open(),
{
    let after = step(Some(ended), next);
    assert(after is None);
}

/// A writer that stops inside the removal leaves the question it was answering: the preparation is still open, and the
/// next writer goes on at the next part.
pub fn a_stopped_removal_is_asked_again(parts: u64)
    requires parts < u64::MAX - 1,
{
    let stopped = step(Some(HeldCopies::Removing { parts }), HeldCopiesStep::Removed { part: parts, more: true });
    assert(stopped == Some(HeldCopies::Removing { parts: (parts + 1) as u64 }));
    let open = stopped.unwrap().is_open();
    let next = stopped.unwrap().next_removal();
    assert(open && next == parts + 1);
    let gone = step(stopped, HeldCopiesStep::Removed { part: next, more: false });
    assert(gone == Some(HeldCopies::Removed));
}

/// A history without the closing record holds an open preparation that nothing closes, also where the history it was cut
/// from closed it later.
pub fn a_cut_before_the_closing_record_never_closes(state: HeldCopies, copies: u64) {
    let short = cut_short(state, false);
    let open = short.is_open();
    let closed = step(Some(short), HeldCopiesStep::Finished { copies });
    assert(open && closed is None);
}

/// The record that closes a preparation changes no answer at an older cut. The copies are hidden there before it, because the
/// preparation is open, and after it. From the closing record on they are shown.
pub fn an_older_cut_answers_the_same_before_and_after_the_close(copies: u64, first: u64, end: u64, cut: u64)
    requires first <= cut, first < end,
{
    let open = HeldCopies::Writing { copies };
    let hidden_before = open.is_open();
    let closed = step(Some(open), HeldCopiesStep::Finished { copies }).unwrap();
    let hidden_after = closed.is_open() || final_later(closed, first, Some(end), cut);
    assert(hidden_before);
    assert(hidden_after == (cut < end));
}

/// Below its first record a preparation changes nothing, so a cut that no preparation spans is read as it was.
pub fn a_cut_below_the_first_copy_hides_nothing(state: HeldCopies, first: u64, ended: Option<u64>, cut: u64)
    requires cut < first,
{
    let hidden = final_later(state, first, ended, cut);
    assert(!hidden);
}

}
