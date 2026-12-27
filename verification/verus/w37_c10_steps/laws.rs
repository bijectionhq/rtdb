//! Composition laws for the pages of closed dependencies, the certified writers, the latency sketch and the drain gate.

use crate::{cell_authority_step, drain_gate_step, sketch_step};
use vstd::prelude::*;

verus! {






/// A verifier never holds more verdicts than its limit.
proof fn the_verdicts_never_pass_their_limit(held: int, limit: int)
    requires 0 <= held <= limit, 0 < limit,
    ensures cell_authority_step::held_after(held, limit) <= limit,
{
}

/// The bucket with the last sample ends every search, so a sketch with samples has each quantile.
proof fn the_last_sample_ends_the_search(asked: u64, count: u64, seen: int, bucket: int)
    requires count > 0, seen + bucket == count,
    ensures sketch_step::total(seen, bucket, sketch_step::rank_in(asked, count) as int) is None,
{
}

/// Without samples no bucket ends the search.
proof fn an_empty_sketch_has_no_quantile(asked: u64)
    ensures sketch_step::total(0, 0, sketch_step::rank_in(asked, 0) as int) == Some(0int),
{
}

/// A greater quantile has no lesser rank.
proof fn ranks_keep_the_order_of_quantiles(one: u64, other: u64, count: u64)
    requires one <= other,
    ensures sketch_step::rank_in(one, count) <= sketch_step::rank_in(other, count),
{
}

/// A call that enters is counted, so the gate has not drained while it is inside.
proof fn a_gate_with_a_call_inside_has_not_drained(closed: bool, later: bool, inside: u64)
    requires drain_gate_step::entry(closed, inside) is Some,
    ensures !drain_gate_step::empty_for_good(later, drain_gate_step::entry(closed, inside)->0),
{
}

/// Nobody enters a gate that has drained, so it stays drained.
proof fn a_drained_gate_admits_nobody(closed: bool, inside: u64)
    requires drain_gate_step::empty_for_good(closed, inside),
    ensures drain_gate_step::entry(closed, inside) is None,
{
}

}
