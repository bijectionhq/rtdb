//! What the custody of a seat keeps over several calls.

use crate::claims::{exact, first, Retained};
use crate::ledger::{stored, Kept, Ledger};
use crate::SegmentId;
use vstd::prelude::*;

verus! {

/// The equality that [`Retained`] needs is the one that numbers have.
proof fn the_number_equals_itself()
    ensures exact::<u64>(),
{
}

/// A verified reply stands although the same packet is reported as uncertain before and after it.
fn no_later_doubt_weakens_a_reply(claim: u64) {
    proof { the_number_equals_itself(); }
    let mut claims: Vec<Retained<u64>> = Vec::new();
    Retained::Uncertain(claim).retain(&mut claims);
    assert(claims@ =~= seq![Retained::Uncertain(claim)]);
    assert(first(claims@, claim, 0));
    Retained::Verified(claim).retain(&mut claims);
    assert(claims@ =~= seq![Retained::Verified(claim)]);
    assert(first(claims@, claim, 0));
    Retained::Uncertain(claim).retain(&mut claims);
    assert(claims@ =~= seq![Retained::Verified(claim)]);
}

/// The end stored for a segment is the highest one that was offered, in whatever order the sets came.
fn a_stored_end_never_falls(segment: SegmentId, a: Kept<u64>, b: Kept<u64>)
    requires a.last.0 < b.last.0,
{
    let mut ledger: Ledger<u64> = Ledger::empty();
    let first_kept = ledger.keep(segment, &b);
    assert(first_kept);
    assert(ledger.sets@.len() == 1 && ledger.sets@[0].0 == segment && ledger.sets@[0].1.last == b.last);
    assert(stored(ledger.sets@, segment, 0));
    let second_kept = ledger.keep(segment, &a);
    assert(!second_kept);
    let read = ledger.of(segment);
    assert(read is Some && read.unwrap().last == b.last);
}

}
