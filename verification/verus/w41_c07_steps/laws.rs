//! Composition laws for the decisions of staging, suspension, grants, submissions, restores, signed names and key states.

use crate::{
    interest_w41_step, key_state::KeyState, lineage_secrets_w41_step, node_heads_w41_step, operators_w41_step, predecessor_w41_step,
    principal_w41_step, signing_domain_w41_step, standing_w41_step, submission_w41_step, submit_w41_step,
};
use vstd::prelude::*;

verus! {

/// What two groups in a row added is what both added together, so no byte is told twice.
proof fn growth_adds_up(first: int, second: int, third: int)
    requires first <= second <= third,
    ensures
        submission_w41_step::growth(first, second) + submission_w41_step::growth(second, third) == submission_w41_step::growth(first, third),
{
}

/// A group that left the queue as it was gives no sample of what a write costs.
proof fn an_idle_group_is_no_sample(before: int, after: int)
    ensures submission_w41_step::counts(submission_w41_step::growth(before, after)) <==> after > before,
{
}

/// The order that began a suspension never begins it again, and another one is refused while the first one stands.
proof fn one_order_suspends(same: bool)
    ensures
        !(standing_w41_step::begun(false, same) is Begins),
        standing_w41_step::begun(false, same) is Refused <==> !same,
{
}

/// The charge of a policy does not depend on the order of its entries.
proof fn a_charge_has_no_order(bytes: int, one: int, other: int)
    requires 0 <= bytes <= usize::MAX, 0 <= one, 0 <= other,
    ensures
        principal_w41_step::charge(principal_w41_step::charge(bytes, one, 32), other, 32)
            == principal_w41_step::charge(principal_w41_step::charge(bytes, other, 32), one, 32),
{
}

/// Another entry never makes a policy cheaper.
proof fn a_charge_only_grows(bytes: int, held: int, fixed: int)
    requires 0 <= bytes <= usize::MAX, 0 <= held, 0 <= fixed,
    ensures bytes <= principal_w41_step::charge(bytes, held, fixed) <= usize::MAX,
{
}

/// A right to read footprints is of no use to a reader that some labels hide rows from.
proof fn a_hidden_row_hides_the_footprint(whole: bool)
    ensures !principal_w41_step::footprint(whole, false),
{
}

/// A condition without guards leaves the count of the submission.
proof fn a_plain_submission_counts_its_own_guards(common: int)
    requires 0 <= common <= usize::MAX,
    ensures submit_w41_step::selecting(common, 0) == common,
{
}

/// A put is live for certain only where no bound of either side can say otherwise.
proof fn a_bound_leaves_a_doubt(other: bool)
    ensures !submit_w41_step::unbounded(true, other), !submit_w41_step::unbounded(other, true),
{
}

/// One order of a restore is admitted over one version of the head.
proof fn a_restore_stands_on_one_version(one: u64, other: u64, expected: u64)
    requires
        node_heads_w41_step::stands(one, expected),
        node_heads_w41_step::stands(other, expected),
    ensures one == other,
{
}

/// Two names that begin each other have one length, so of two names the longer one alone can begin with the other.
proof fn names_that_begin_each_other_are_as_long(one: int, other: int)
    requires
        signing_domain_w41_step::fits(one, other),
        signing_domain_w41_step::fits(other, one),
    ensures one == other,
{
}

/// No last byte ends both a raw name and that of an envelope.
proof fn a_last_byte_tells_the_kind(last: u8)
    ensures signing_domain_w41_step::ends(true, last) != signing_domain_w41_step::ends(false, last),
{
}

/// A family whose key was destroyed, or never made, has none.
proof fn only_one_state_is_live(state: KeyState)
    requires lineage_secrets_w41_step::live(state),
    ensures !(state is Destroyed), !(state is Absent),
{
}

/// The node that an operator started is held from then on, so no second one starts.
proof fn a_node_starts_once(held: bool, reports: bool, evidence: bool)
    requires operators_w41_step::starts(held, reports, evidence),
    ensures !held, !operators_w41_step::starts(true, reports, evidence),
{
}

/// A block that an edit is judged against is asked at every later cut too.
proof fn a_later_cut_asks_no_less(created: u64, through: u64, later: u64, overlaps: bool)
    requires
        predecessor_w41_step::asked(created, through, overlaps),
        through <= later,
    ensures predecessor_w41_step::asked(created, later, overlaps),
{
}

/// A commit that leaves the registry as it was writes none, and any other writes the one that it left.
proof fn a_registry_is_written_as_it_stands<T>(changed: bool, next: T)
    ensures
        interest_w41_step::written(changed, next) is Some <==> changed,
        interest_w41_step::written(changed, next) matches Some(left) ==> left == next,
{
}

}
