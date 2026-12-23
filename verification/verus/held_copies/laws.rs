// The copies of an erase are final or they go (spec/erasure.allium `HeldCopiesAreFinalOrGone`).
use crate::held_copies_step::{cut_short, step, HeldCopies, HeldCopiesStep};
use vstd::prelude::*;

verus! {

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

}
