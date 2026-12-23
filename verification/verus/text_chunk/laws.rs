use crate::production::{Progress, after, sound, step};
use vstd::prelude::*;

verus! {

/// LAW: chunk after chunk, a read that never stops early is given every candidate after its cursor, each from the ordered
/// part.
pub fn the_chunks_reach_every_candidate(len: usize, resumed: usize, count: usize) -> (end: Progress)
    requires resumed <= len, count > 0,
    ensures sound(end), end.consumed == len,
{
    let mut at = Progress { len, ordered: resumed, consumed: resumed, resumed };
    while at.consumed < at.len
        invariant sound(at), at.len == len, count > 0,
        decreases at.len - at.consumed,
    {
        let next = step(at, count);
        let ghost before = at;
        at = Progress { len: at.len, ordered: at.ordered + next.take, consumed: next.end, resumed: at.resumed };
        assert(at == after(before, next));
    }
    at
}

/// LAW: the next candidate is asked before a selection only where an earlier selection put it in its place.
pub fn no_candidate_is_asked_out_of_its_place(at: Progress, count: usize)
    requires sound(at),
{
    let next = step(at, count);
    assert(next.led ==> at.resumed < at.ordered);
    assert(at.ordered == at.resumed ==> !next.led);
}

}
