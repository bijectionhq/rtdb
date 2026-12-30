use vstd::prelude::*;

use crate::claim_step::{ClaimEnd, PlaceAfter, asks_place, claim_end, fired_outcome};
use crate::collection_step::after_collection;
use crate::disposable_step::{Recorded, disposal_order, eligible};

verus! {

/// A drop carries its own order through both the eligibility check and the later lookup.
fn dropped_order<D>(end: u64, order: &D) {
    let found = match eligible(Recorded::Dropped(end), Some(order)) {
        None => None,
        Some(over) => match disposal_order(&over) {
            Some(saved) => Some(*saved),
            None => None,
        },
    };
    assert(found == Some(order));
}

/// Collection and settlement can read the clock at different times.
fn collection_claim(
    pending: usize, revisit: Option<i64>, collected_at: i64, settled_at: i64, after: PlaceAfter,
) -> (out: (ClaimEnd, i64))
    ensures
        out.0 is Discharge <==> pending == 0 && revisit is None && after is Here,
        out.0 is Unsettled <==> after is Unread,
        out.0 is AtTime <==> pending == 0 && after is Here && (
            match revisit { Some(at) => at > collected_at, None => false }
        ),
        out.0 is AtTime ==> (match revisit {
            Some(at) => out.1 == (if at >= settled_at { at } else { settled_at }),
            None => false,
        }),
{
    let outcome = after_collection(pending, revisit, collected_at);
    let (fired, again_at, _) = fired_outcome(outcome, settled_at);
    let check_place = asks_place(fired);
    assert(check_place);
    (claim_end(fired, after), again_at)
}

}
