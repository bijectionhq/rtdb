// What a certified walk of a dropped log's last segment has opened (`rtdb_log::ended::LogEnded::certify_held_tail`).
use crate::tail_step::{complete, extends, frame_at, full_span, next_position};
use vstd::prelude::*;

verus! {

/// A frame taken by the certified walk is at its unique one-based physical position.
pub fn every_slot_opens_inside_the_signed_span(previous: u64, last: u64, count: usize, offset: usize) {
    let full = full_span(previous, last, count);
    let point = frame_at(previous, last, offset);
    if full {
        assert(point is Some <==> offset < count);
        if let Some(at) = point {
            assert(at - previous - 1 == offset);
            assert(at == last <==> offset + 1 == count);
        }
    }
}

/// One of the first `count` batches, each over `(previous_last, last]`, holds the position `at`.
pub open spec fn covered(batches: Seq<(u64, u64)>, count: int, at: int) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] batches[i]).0 < at && at <= batches[i].1
}

/// A walk that takes only batches which extend it and stops at the end has opened every position of the segment, and its
/// last batch is the one that the drop selected.
pub fn a_certified_walk_leaves_no_gap(before: u64, end: u64, batches: &[(u64, u64)], reseals: &[bool]) -> (out: bool)
    requires
        before <= end,
        reseals@.len() == batches@.len(),
    ensures
        out ==> forall|at: int| before < at <= end ==> #[trigger] covered(batches@, batches@.len() as int, at),
        out && before < end ==> batches@.len() > 0 && reseals@[batches@.len() - 1],
{
    let mut through = before;
    let mut next = 0usize;
    while next < batches.len()
        invariant
            next <= batches@.len(),
            reseals@.len() == batches@.len(),
            before <= through <= end,
            next == 0 ==> through == before,
            next > 0 && through == end ==> reseals@[next - 1],
            forall|at: int| before < at <= through ==> #[trigger] covered(batches@, next as int, at),
        decreases batches@.len() - next,
    {
        let at = match next_position(through, end) {
            Some(at) => at,
            None => return false,
        };
        let (previous_last, last) = batches[next];
        if !extends(through, end, previous_last, last, true, reseals[next]) {
            return false;
        }
        proof {
            assert(previous_last < at <= last);
            assert forall|at: int| before < at <= last implies #[trigger] covered(batches@, next + 1, at) by {
                if at <= through {
                    assert(covered(batches@, next as int, at));
                    let i = choose|i: int| 0 <= i < next && (#[trigger] batches@[i]).0 < at && at <= batches@[i].1;
                    assert(0 <= i < next + 1 && batches@[i].0 < at && at <= batches@[i].1);
                } else {
                    assert(batches@[next as int].0 < at && at <= batches@[next as int].1);
                }
            }
        }
        through = last;
        next = next + 1;
    }
    complete(through, end, true)
}

}
