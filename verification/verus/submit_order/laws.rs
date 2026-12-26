use crate::guard_order::{Part, begins, part_of, start};
use crate::order::{Lane, select, selects};
use vstd::prelude::*;

verus! {

/// Resolving a refusal index and rebasing it within its own part loses no position.
/// A saturated offset for an unreachable alternative cannot become a real guard.
pub(crate) fn guard_position(index: usize, selection: usize, primary: usize) -> (out: (Part, usize))
    ensures
        begins(out.0, selection as int, primary as int) + out.1 == index,
        out.0 is Selection ==> out.1 < selection,
        out.0 is Primary ==> out.1 < primary,
        out.0 is Alternative ==> selection + primary <= usize::MAX,
{
    let part = part_of(index, selection, primary);
    let base = start(part, selection, primary);
    (part, index - base)
}

proof fn membership(lanes: Seq<Lane>, lane: Lane, slots: Seq<usize>, i: usize)
    requires
        selects(lanes, lane, slots, lanes.len() as int),
        i < lanes.len(),
    ensures slots.contains(i) == (lanes[i as int] == lane),
{
    if slots.contains(i) {
        let j = choose|j: int| 0 <= j < slots.len() && slots[j] == i;
        assert(lanes[slots[j] as int] == lane);
    }
}

/// The three passes over an arm give each original slot to exactly one pass.
pub(crate) fn partition(lanes: &[Lane], i: usize)
    requires i < lanes.len(),
{
    let home = select(lanes, Lane::Home);
    let span = select(lanes, Lane::Span);
    let terminal = select(lanes, Lane::Terminal);
    proof {
        membership(lanes@, Lane::Home, home@, i);
        membership(lanes@, Lane::Span, span@, i);
        membership(lanes@, Lane::Terminal, terminal@, i);
        let h = home@.contains(i);
        let s = span@.contains(i);
        let t = terminal@.contains(i);
        assert((h && !s && !t) || (!h && s && !t) || (!h && !s && t));
    }
}

}
