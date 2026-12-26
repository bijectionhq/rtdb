//! Composition laws for the six production decisions.

use crate::{
    cold_erasure_step as cold, fence_recovery_step as page, fences_step as wire,
    reactors_step as workers, relay_step as relay, row_batch_policy_step as batch,
};
use vstd::prelude::*;

verus! {

proof fn inherited_manifests_follow_live_ones(roots: usize, births: usize)
    requires roots > 0, births > 0,
    ensures
        cold::initial(roots, births) == Some(cold::Source::Roots),
        cold::following(cold::Source::Roots, births) == Some(cold::Source::Births),
        cold::following(cold::Source::Births, births) is None,
{
}

proof fn nonempty_lists_are_both_retained(held: usize, added: usize)
    requires held > 0, added > 0,
    ensures
        cold::union_of(held, added) is IntoHeld || cold::union_of(held, added) is IntoAdded,
        cold::union_of(held, added) is IntoAdded ==> added > held,
{
}

proof fn a_cursor_excludes_exactly_the_prefix(cursor: u128, id: u128)
    ensures page::includes(page::start(Some(cursor)), id) <==> cursor < id,
{
}

proof fn lookahead_resumes_at_the_last_returned_ledger(cursor: u128, id: u128, limit: usize)
    requires cursor < id, limit > 0,
    ensures
        page::action(page::start(Some(cursor)), id, limit, limit) is More,
        page::continuation(limit, true) == Some((limit - 1) as usize),
        page::continuation(limit, false) is None,
{
}

proof fn only_the_first_workers_gain_one(base: usize, remainder: usize, early: usize, late: usize)
    requires base < usize::MAX, early < remainder <= late,
    ensures workers::allotted(base, remainder, early) == workers::allotted(base, remainder, late) + 1,
{
}

proof fn more_workers_cannot_repair_a_short_budget(total: usize, count: usize, more: usize, limit: usize)
    requires total < count <= more,
    ensures !workers::admissible(total, more, limit),
{
}

proof fn a_direct_leaf_needs_both_scans_and_a_typed_crossing(
    nested: bool, cross: bool, conditioned: bool, left: bool, right: bool, typed: bool, spans: bool,
)
    requires
        batch::candidate(nested, cross, conditioned),
        batch::pair(left, right),
        batch::accepted(typed, spans),
    ensures !nested && !cross && conditioned && left && right && typed && spans,
{
}

proof fn an_extra_nanosecond_at_a_second_boundary_rounds_up(seconds: u64)
    requires relay::span(seconds, 0) < u64::MAX,
    ensures relay::capped(relay::span(seconds, 1)) == relay::capped(relay::span(seconds, 0)) + 1,
{
}

proof fn overflow_never_shortens_a_relay_observation(seconds: u64, nanos: u32)
    requires relay::span(seconds, nanos) > u64::MAX,
    ensures relay::capped(relay::span(seconds, nanos)) == u64::MAX,
{
}

/// The rate conversion belongs to Logkeeper. These are its exact input and output checks.
fn handoff_reserves_one_millisecond_and_delivery_requires_a_count(margin: u64, counted: u64) {
    let remaining = relay::after_handoff(margin);
    let allowance = relay::positive(counted);
    assert((remaining is Some) == (margin >= 1_000));
    assert((remaining == Some(0u64)) == (margin == 1_000));
    assert((allowance is Some) == (counted > 0));
    assert(allowance matches Some(us) ==> us == counted && us > 0);
}

proof fn a_wire_name_contains_only_ascii(bytes: Seq<u8>, limit: usize, i: int)
    requires wire::accepted(bytes, limit), 0 <= i < bytes.len(),
    ensures bytes[i] < 128,
{
    assert(wire::allowed(bytes[i]));
}

proof fn a_larger_limit_preserves_an_accepted_name(bytes: Seq<u8>, small: usize, large: usize)
    requires wire::accepted(bytes, small), small <= large,
    ensures wire::accepted(bytes, large),
{
}

}
