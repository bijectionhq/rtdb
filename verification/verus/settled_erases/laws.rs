use crate::order::{Review, Settled, Step, raised};
use vstd::prelude::*;

verus! {

/// The positions of a ledger's entries, ascending. The entry of number `n` is the one at `n - 1`.
spec fn ledger(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
}

/// `settled` names an entry of the ledger, and `done` holds of every entry up to it.
spec fn honest(positions: Seq<u64>, done: spec_fn(u64) -> bool, settled: Option<Settled>) -> bool {
    match settled {
        None => true,
        Some(last) => 1 <= last.entries <= positions.len() && positions[last.entries - 1] == last.through
            && forall|i: int| 0 <= i < last.entries ==> done(#[trigger] positions[i]),
    }
}

/// A word that is honest passes no erase that is not settled: each such entry lies above it.
proof fn no_unsettled_erase_lies_below(positions: Seq<u64>, done: spec_fn(u64) -> bool, settled: Settled, i: int)
    requires ledger(positions), honest(positions, done, Some(settled)), 0 <= i < positions.len(), !done(positions[i]),
    ensures positions[i] > settled.through,
{
    if i < settled.entries {
        assert(done(positions[i]));
    }
}

/// Raising keeps the word honest, whoever raised it before, if each finished review is of a settled erase.
fn raising_never_passes_an_unsettled_erase(
    settled: Option<Settled>, review: Review, Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>,
) -> (out: Option<Settled>)
    requires
        ledger(positions), honest(positions, done, settled),
        1 <= review.entry() <= positions.len(), positions[review.entry() - 1] == review.at(),
        review.done() == 5 ==> done(review.at()),
    ensures
        out is Some ==> honest(positions, done, out),
        out matches Some(next) ==> (settled matches Some(last) ==> last.through < next.through),
{
    let out = raised(settled, review);
    proof {
        if let Some(next) = out {
            assert forall|i: int| 0 <= i < next.entries implies done(#[trigger] positions[i]) by {
                if i < next.entries - 1 {
                    assert(settled is Some);
                }
            }
        }
    }
    out
}

/// The five readings in their order finish a review. A failed one ends it.
fn five_readings_in_their_order_finish_a_review(
    position: u64, number: u64, receipts: bool, sources: bool, deadlines: bool, images: bool, family: bool,
) {
    let begun = Review::of(position, number);
    let Some(after) = begun.passed(Step::Receipt, receipts) else { assert(!receipts); return; };
    let Some(after) = after.passed(Step::Sources, sources) else { assert(!sources); return; };
    let Some(after) = after.passed(Step::Deadlines, deadlines) else { assert(!deadlines); return; };
    let Some(after) = after.passed(Step::Images, images) else { assert(!images); return; };
    let Some(after) = after.passed(Step::Family, family) else { assert(!family); return; };
    assert(after.done() == 5);
    let first = raised(None, after);
    assert(first is Some <==> number == 1 && position < u64::MAX);
}

/// The family is never read before the images: such a review is over.
fn the_family_is_read_after_the_images(review: Review)
    requires review.done() == 3,
{
    let early = review.passed(Step::Family, true);
    assert(early is None);
}

}
