//! A reverse read can stop between any two markers. Compare its
//! streaming state to the full ordered history an offline audit sees.
//! The audit can name both sides of a page break. The reader receives
//! only each opened entry, once, and the previous boundary.

use crate::chain::{Named, accepts as forward, legal, links};
use crate::reverse::{RestoreBoundary, RestoreStep, accepts, represents};
use vstd::prelude::*;

verus! {

type Rows = Seq<Named>;

pub(crate) open(crate) spec fn physical(slots: Seq<u64>) -> bool {
    forall|i: int| 0 <= i < slots.len() ==> 0 < (#[trigger] slots[i])
        && (i + 1 < slots.len() ==> slots[i] < slots[i + 1])
}

pub(crate) open(crate) spec fn permits(h: Rows, slots: Seq<u64>, i: int) -> bool {
    &&& 0 < slots[i]
    &&& h[i].1.record(h[i].0)
    &&& i + 1 < h.len() ==> {
        &&& h[i + 1].0 == Some(h[i].1.marker.0)
        &&& h[i].1.marker_commit.unwrap().0 < h[i + 1].1.marker_commit.unwrap().0
        &&& slots[i] < slots[i + 1]
    }
    &&& forall|j: int| i < j < h.len() ==>
        !(h[i].1.cap.0 < (#[trigger] h[j]).1.cap.0 < h[i].1.marker.0)
}

pub(crate) open(crate) spec fn row(h: Rows, slots: Seq<u64>, i: int) -> bool {
    permits(h, slots, i) && (h[i].0 is None <==> i == 0)
}

#[verifier::opaque]
pub(crate) open(crate) spec fn ready(h: Rows, slots: Seq<u64>, from: int) -> bool {
    forall|i: int| from <= i < h.len() ==> #[trigger] row(h, slots, i)
}

pub(crate) proof fn directions(h: Rows, slots: Seq<u64>)
    requires h.len() == slots.len(),
    ensures ready(h, slots, 0) == (physical(slots) && legal(h)),
{
    reveal(ready);
    reveal(legal);
    if ready(h, slots, 0) {
        assert forall|i: int| 0 <= i < slots.len() implies 0 < (#[trigger] slots[i])
            && (i + 1 < slots.len() ==> slots[i] < slots[i + 1]) by {
            assert(row(h, slots, i));
        }
        assert forall|i: int| 0 <= i < h.len() implies
            forward(links(h.take(i)), (#[trigger] h[i]).0, h[i].1) by {
            assert(row(h, slots, i));
            if i > 0 {
                assert(row(h, slots, i - 1));
                assert(links(h.take(i))[i - 1] == h[i - 1].1);
            }
            assert forall|j: int| 0 <= j < links(h.take(i)).len() implies
                !((#[trigger] links(h.take(i))[j]).cap.0 < h[i].1.cap.0 < links(h.take(i))[j].marker.0) by {
                assert(row(h, slots, j));
                assert(links(h.take(i))[j] == h[j].1);
            }
        }
    }
    if physical(slots) && legal(h) {
        assert forall|i: int| 0 <= i < h.len() implies #[trigger] row(h, slots, i) by {
            assert(forward(links(h.take(i)), h[i].0, h[i].1));
            if i + 1 < h.len() {
                assert(forward(links(h.take(i + 1)), h[i + 1].0, h[i + 1].1));
                assert(links(h.take(i + 1))[i] == h[i].1);
            }
            assert forall|j: int| i < j < h.len() implies
                !(h[i].1.cap.0 < (#[trigger] h[j]).1.cap.0 < h[i].1.marker.0) by {
                assert(forward(links(h.take(j)), h[j].0, h[j].1));
                assert(links(h.take(j))[i] == h[i].1);
            }
        }
    }
}

spec fn caps(h: Rows, at: int) -> Seq<u64> {
    Seq::new((h.len() - at) as nat, |j: int| h[h.len() - 1 - j].1.cap.0)
}

spec fn cursor(h: Rows, slots: Seq<u64>, at: int, b: Option<RestoreBoundary>) -> bool {
    &&& represents(b, caps(h, at))
    &&& if at == h.len() { b is None } else {
        &&& b is Some
        &&& h[at].0 == Some(b.unwrap().bounds().0)
        &&& slots[at] == b.unwrap().bounds().1
        &&& h[at].1.marker_commit.unwrap().0 == b.unwrap().bounds().2
    }
}

proof fn boundary(h: Rows, slots: Seq<u64>, i: int, b: Option<RestoreBoundary>)
    requires 0 <= i < h.len(), cursor(h, slots, i + 1, b), ready(h, slots, i + 1),
    ensures
        caps(h, i) == caps(h, i + 1).push(h[i].1.cap.0),
        accepts(b, h[i].1, h[i].0, slots[i], caps(h, i + 1)) == permits(h, slots, i),
        ready(h, slots, i) == row(h, slots, i),
{
    reveal(ready);
    let all = caps(h, i + 1);
    assert(caps(h, i) =~= all.push(h[i].1.cap.0));
    if accepts(b, h[i].1, h[i].0, slots[i], all) {
        assert forall|j: int| i < j < h.len() implies
            !(h[i].1.cap.0 < (#[trigger] h[j]).1.cap.0 < h[i].1.marker.0) by {
            assert(all[h.len() - j - 1] == h[j].1.cap.0);
            assert(all.contains(h[j].1.cap.0));
        }
    }
    if permits(h, slots, i) {
        assert forall|q: u64| #[trigger] all.contains(q) implies
            !(h[i].1.cap.0 < q < h[i].1.marker.0) by {
            let j = choose|j: int| 0 <= j < all.len() && all[j] == q;
            assert(h[h.len() - j - 1].1.cap.0 == q);
        }
    }
}

proof fn suffix(h: Rows, slots: Seq<u64>, stop: int, i: int)
    requires stop <= i, ready(h, slots, stop),
    ensures ready(h, slots, i),
{
    reveal(ready);
}

/// From any matching prior page, the only inputs needed to resume are
/// the cursor and the next nonempty slice of opened entries. Index zero
/// denotes birth in this full history, never a floor certificate.
fn visit(
    page: &[Named], positions: &[u64], birth: bool, mut state: Option<RestoreBoundary>,
    Ghost(h): Ghost<Rows>, Ghost(slots): Ghost<Seq<u64>>, Ghost(stop): Ghost<int>,
) -> (out: RestoreStep)
    requires
        h.len() == slots.len(),
        0 <= stop < stop + page@.len() <= h.len(),
        birth == (stop == 0),
        page@ == h.subrange(stop, stop + page@.len()),
        positions@ == slots.subrange(stop, stop + page@.len()),
        ready(h, slots, stop + page@.len()),
        cursor(h, slots, stop + page@.len(), state),
    ensures
        !(out is Discontinuous) <==> ready(h, slots, stop),
        out is Birth <==> birth && ready(h, slots, 0),
        out matches RestoreStep::Earlier(next) ==> !birth && cursor(h, slots, stop, Some(next)),
{
    let mut at = page.len();
    loop
        invariant
            h.len() == slots.len(),
            0 <= stop,
            0 < at <= page@.len(),
            stop + page@.len() <= h.len(),
            birth == (stop == 0),
            page@ == h.subrange(stop, stop + page@.len()),
            positions@ == slots.subrange(stop, stop + page@.len()),
            ready(h, slots, stop + at),
            cursor(h, slots, stop + at, state),
        decreases at,
    {
        let i = at - 1;
        let (named, link) = page[i];
        proof {
            boundary(h, slots, stop + i, state);
            if ready(h, slots, stop) { suffix(h, slots, stop, stop + i); }
            assert(page@[i as int] == h[stop + i]);
            assert(positions@[i as int] == slots[stop + i]);
        }
        let decision = RestoreBoundary::step(state, link, named, positions[i], Ghost(caps(h, stop + at)));
        match decision {
            RestoreStep::Discontinuous => return RestoreStep::Discontinuous,
            RestoreStep::Birth => {
                if birth && i == 0 { return RestoreStep::Birth; }
                return RestoreStep::Discontinuous;
            },
            RestoreStep::Earlier(next) => {
                if i == 0 {
                    if birth { return RestoreStep::Discontinuous; }
                    return RestoreStep::Earlier(next);
                }
                state = Some(next);
                at = i;
            }
        }
    }
}

/// Any split. The second page has no access to the first page in the
/// loop. It reuses the issued boundary. A cut at either end reads one page.
fn split(h: &[Named], slots: &[u64], cut: usize) -> (ok: bool)
    requires h@.len() == slots@.len(), cut <= h@.len(),
    ensures ok == (legal(h@) && physical(slots@)),
{
    proof {
        directions(h@, slots@);
        reveal(ready);
        assert(ready(h@, slots@, h@.len() as int));
        assert(cursor(h@, slots@, h@.len() as int, None));
    }
    let n = h.len();
    if n == 0 { return true; }
    if cut == 0 || cut == n {
        assert(h@.subrange(0, n as int) =~= h@);
        assert(slots@.subrange(0, n as int) =~= slots@);
        let end = visit(h, slots, true, None, Ghost(h@), Ghost(slots@), Ghost(0));
        return matches!(end, RestoreStep::Birth);
    }
    let (older, newer) = h.split_at(cut);
    let (early, late) = slots.split_at(cut);
    let RestoreStep::Earlier(next) = visit(
        newer, late, false, None, Ghost(h@), Ghost(slots@), Ghost(cut as int),
    ) else {
        proof {
            if ready(h@, slots@, 0) { suffix(h@, slots@, 0, cut as int); }
        }
        return false;
    };
    let end = visit(older, early, true, Some(next), Ghost(h@), Ghost(slots@), Ghost(0));
    matches!(end, RestoreStep::Birth)
}

} // verus!
