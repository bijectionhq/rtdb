// What stands at the place of one purge receipt.
use crate::{register::Ruling, step::{Receipt, preparing, withdrawing}};
use vstd::prelude::*;

verus! {

/// PURGE-RECEIPT-1: a published receipt is final.
fn a_published_receipt_is_never_written_over<P: Clone>(held: Receipt<P>, receipt: &P)
    requires held is PublishedDelta,
{
    let propose = preparing(Some(&held), receipt);
    let withdraw = withdrawing(Some(&held));
    assert(!(propose is Write) && !(withdraw is Write));
}

/// PURGE-RECEIPT-2: the first proposal stands until it is withdrawn, and the next one takes its place then.
fn the_first_proposal_wins<P: Clone>(first: Receipt<P>, second: &P)
    requires first is Prepared,
{
    let early = preparing(Some(&first), second);
    assert(early is Keep);
    let withdraw = withdrawing(Some(&first));
    assert(withdraw is Write);
    if let Ruling::Write(withdrawn) = withdraw {
        let later = preparing(Some(&withdrawn), second);
        assert(later is Write);
    }
}

}
