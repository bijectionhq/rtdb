use crate::arm::{AfterPass, Next, Pass, after_pass, after_scope, binds_later};
use crate::guard_order::{Part, begins, part_of, start};
use crate::order::{Lane, select, selects};
use crate::page::{is_alone, tells_only_its_cut};
use vstd::prelude::*;

verus! {

/// A candidate can choose the alternative. A later change of evidence can only invalidate the binding pass.
fn only_the_candidate_can_switch(fits: bool, still_fits: bool) {
    let decision = after_scope(Pass::ScopedCandidate, fits);
    let following = after_pass(Pass::ScopedCandidate, matches!(decision, Next::Alternative), true);
    if fits {
        assert(decision is Again);
        assert(following == AfterPass::Go(Pass::ScopedPrimary));
        if let AfterPass::Go(last) = following {
            let result = after_scope(last, still_fits);
            assert(result == (if still_fits { Next::Primary } else { Next::Moved }));
        }
    } else {
        assert(decision is Alternative);
        assert(following is Take);
    }
}

/// Neither a standalone maintenance page nor a cut-only erase receipt admits a competing arm.
fn deferred_bindings_require_a_choice(
    operations: usize, guards: usize, alternative: bool, timed: bool, cancelled: usize, erases: bool,
    primary: bool, conditional: bool, binds: bool,
) {
    let alone = is_alone(operations, guards, alternative, timed);
    let cut = tells_only_its_cut(guards, alternative, cancelled, erases);
    let deferred = binds_later(primary, alternative, conditional, binds);
    assert(alone || cut ==> !deferred);
}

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
