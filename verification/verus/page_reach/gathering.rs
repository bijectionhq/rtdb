// The production page decision over any sequence of answers, and the place of a decision over any set of readings.
use crate::pages::{after_page, began_after, earlier, is_whole, Page, Progress};
use vstd::prelude::*;

verus! {
// The only sequence of answers that a deletion may read an absence from.
spec fn whole(pages: Seq<Page>) -> bool {
    pages.len() > 0 && pages.last() is Last && forall|i: int| 0 <= i < pages.len() - 1 ==> #[trigger] pages[i] is More
}

fn gathered(pages: &[Page]) -> (out: bool)
    ensures out == whole(pages@),
{
    let mut progress = Progress::Open;
    let mut i: usize = 0;
    while i < pages.len()
        invariant
            i <= pages.len(),
            progress is Open <==> forall|j: int| 0 <= j < i ==> #[trigger] pages@[j] is More,
            progress is Ended <==> whole(pages@.take(i as int)),
        decreases pages.len() - i,
    {
        let ghost before = pages@.take(i as int);
        let ghost after = pages@.take(i as int + 1);
        proof {
            assert(after.last() == pages@[i as int]);
            assert(forall|j: int| 0 <= j < i ==> #[trigger] after[j] == pages@[j]);
            assert(forall|j: int| 0 <= j < i ==> #[trigger] before[j] == pages@[j]);
            if i > 0 {
                assert(before.last() == pages@[i as int - 1]);
                assert(after[i as int - 1] == pages@[i as int - 1]);
            }
            if !(progress is Open) && whole(after) {
                assert forall|j: int| 0 <= j < i implies #[trigger] pages@[j] is More by {
                    assert(after[j] == pages@[j]);
                }
                assert(false);
            }
        }
        progress = after_page(progress, pages[i]);
        i += 1;
    }
    proof { assert(pages@.take(i as int) =~= pages@); }
    is_whole(progress)
}

// A listing that stops at a page with a continuation, or that met a refusal anywhere, is not whole.
proof fn partial_is_refused(pages: Seq<Page>, at: int)
    requires 0 <= at < pages.len(), pages[at] is Refused || at == pages.len() - 1 && pages[at] is More,
    ensures !whole(pages),
{
}

// The place that a deletion compares with its probe. It follows the probe only if every reading does.
fn follows(readings: &[u64], seen: u64) -> (out: bool)
    requires readings.len() > 0,
    ensures out <==> forall|i: int| 0 <= i < readings.len() ==> #[trigger] readings@[i] > seen,
{
    let mut since = readings[0];
    let mut i: usize = 1;
    while i < readings.len()
        invariant
            1 <= i <= readings.len(),
            forall|j: int| 0 <= j < i ==> since <= #[trigger] readings@[j],
            exists|j: int| 0 <= j < i && since == #[trigger] readings@[j],
        decreases readings.len() - i,
    {
        let ghost held = choose|j: int| 0 <= j < i && since == #[trigger] readings@[j];
        since = earlier(since, readings[i]);
        proof { assert(since == readings@[held] || since == readings@[i as int]); }
        i += 1;
    }
    began_after(since, seen)
}
}
