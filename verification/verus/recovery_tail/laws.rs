// What a recovery replays, from the production type `FencedTail` in `writer/src/recovery/tail.rs`.
//
// A segment is represented by the positions it holds. `recovers` drives the production calls over any walk, as
// `walk_through_mode` and `walk_covered_predecessors` do, and every position above the root is in exactly one segment of
// the tail it returns.
//
// Boundary facts, stated and not proved here:
// - the end passed for a segment is the one `SegmentGenesis::continuation_of` verified from the successor's fence;
// - `through` is the root image's own position, which `check_replay_base` and `check_fenced_image` authenticate.
use crate::tail::FencedTail;
use vstd::prelude::*;

verus! {

pub open spec fn holds(span: (u64, u64), at: int) -> bool {
    span.0 <= at <= span.1
}

/// The spans, newest first, are adjacent from `low` up to `top`, which is left out. A segment fenced before its first
/// record holds nothing.
pub open spec fn tiles(spans: Seq<(u64, u64)>, low: u64, top: u64) -> bool
    decreases spans.len(),
{
    &&& 0 < low
    &&& if spans.len() == 0 { low == top } else {
        &&& spans.last().0 == low
        &&& low <= spans.last().1 + 1 <= u64::MAX
        &&& tiles(spans.drop_last(), (spans.last().1 + 1) as u64, top)
    }
}

/// Every position the walk passed is in one of its segments.
pub proof fn holder(spans: Seq<(u64, u64)>, low: u64, top: u64, at: int) -> (i: int)
    requires tiles(spans, low, top), low <= at < top,
    ensures 0 <= i < spans.len(), holds(spans[i], at),
    decreases spans.len(),
{
    if at <= spans.last().1 {
        spans.len() - 1
    } else {
        let i = holder(spans.drop_last(), (spans.last().1 + 1) as u64, top, at);
        assert(spans.drop_last()[i] == spans[i]);
        i
    }
}

/// Every segment of the walk begins at or above its lowest position.
pub proof fn above(spans: Seq<(u64, u64)>, low: u64, top: u64, i: int)
    requires tiles(spans, low, top), 0 <= i < spans.len(),
    ensures low <= spans[i].0,
    decreases spans.len(),
{
    if i < spans.len() - 1 {
        above(spans.drop_last(), (spans.last().1 + 1) as u64, top, i);
        assert(spans.drop_last()[i] == spans[i]);
    }
}

/// No position is in two segments, so replay applies each record once.
pub proof fn once(spans: Seq<(u64, u64)>, low: u64, top: u64, i: int, j: int, at: int)
    requires tiles(spans, low, top), 0 <= i < j < spans.len(), holds(spans[i], at),
    ensures !holds(spans[j], at),
    decreases spans.len(),
{
    assert(spans.drop_last()[i] == spans[i]);
    if j == spans.len() - 1 {
        above(spans.drop_last(), (spans.last().1 + 1) as u64, top, i);
    } else {
        assert(spans.drop_last()[j] == spans[j]);
        once(spans.drop_last(), (spans.last().1 + 1) as u64, top, i, j, at);
    }
}

/// Position `at` is held by some segment of `tail`.
pub open spec fn covered_at(tail: Seq<(u64, u64)>, at: int) -> bool {
    exists|i: int| 0 <= i < tail.len() && #[trigger] holds(tail[i], at)
}

/// The positions above `through` and below `top` are each in exactly one segment of `tail`.
pub open spec fn complete(tail: Seq<(u64, u64)>, through: u64, top: u64) -> bool {
    &&& forall|at: int| through < at < top ==> #[trigger] covered_at(tail, at)
    &&& forall|i: int, j: int, at: int| 0 <= i < j < tail.len() && #[trigger] holds(tail[i], at)
        ==> !(#[trigger] holds(tail[j], at))
}

/// Whatever segments a walk offers, the tail it opens with misses no record above its root and repeats none.
pub fn recovers(top: u64, offered: &Vec<(u64, u64)>, through: u64) -> (out: Option<Vec<(u64, u64)>>)
    requires 0 < top,
    ensures out matches Some(tail) ==> complete(tail@, through, top),
{
    let mut walk = FencedTail::<(u64, u64)>::below(top);
    let mut next = 0usize;
    while next < offered.len()
        invariant
            next <= offered.len(),
            tiles(walk.segments(), walk.low(), top),
        decreases offered.len() - next,
    {
        let span = offered[next];
        let ghost before = walk.segments();
        if !walk.extend(span, span.0, span.1) { return None; }
        proof { assert(before.push(span).drop_last() =~= before); }
        next += 1;
    }
    let ghost spans = walk.segments();
    let ghost low = walk.low();
    let (_, tail) = match walk.opened((), through) { Some(opened) => opened, None => return None };
    proof {
        let count = spans.len() as int;
        assert forall|at: int| through < at < top implies #[trigger] covered_at(tail@, at) by
        {
            let i = holder(spans, low, top, at);
            assert(tail@[count - 1 - i] == spans[i]);
            assert(holds(tail@[count - 1 - i], at));
        }
        assert forall|i: int, j: int, at: int| 0 <= i < j < tail@.len() && #[trigger] holds(tail@[i], at)
            implies !(#[trigger] holds(tail@[j], at)) by
        {
            assert(tail@[i] == spans[count - 1 - i]);
            assert(tail@[j] == spans[count - 1 - j]);
            if holds(tail@[j], at) { once(spans, low, top, count - 1 - j, count - 1 - i, at); }
        }
    }
    Some(tail)
}

} // verus!
