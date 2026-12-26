//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {



/// A clock that goes on leaves no due tried for a shorter time.
proof fn a_later_clock_waits_no_shorter(one: i64, other: i64, wait: i64)
    requires one <= other,
    ensures ranges_step::moved(one, wait) <= ranges_step::moved(other, wait),
{
}

/// A desk whose clock goes on and whose dues stand near looks for no wrong one.
proof fn a_steady_clock_looks_for_nothing(now: i64, read_at: i64)
    requires read_at <= now,
    ensures !ranges_step::looks(false, now, read_at),
{
}

/// Even a later nonterminal argument cannot restore projection demand after a known answer.
fn a_skipped_suffix_cannot_attach_sleep(index: usize, selected_later: bool) {
    let closed = crate::expression_step::still_reaches(true, true);
    let later = crate::expression_step::still_reaches(closed, selected_later);
    let rule = crate::expression_step::argument_rule(crate::expression_step::ArgumentUse::Coalesce, index, later);
    let demand = crate::expression_step::argument_demand(crate::expression_step::EffectDemand::Projection, rule);
    let answer = crate::expression_step::sleep_answer(demand, false, true);
    assert(answer is Null);
}

}
