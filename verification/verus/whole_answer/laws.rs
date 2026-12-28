//! Domain, width and accounting laws for group fragments.

use crate::group_limits::*;
use vstd::prelude::*;

verus! {

/// Count and extrema use the same integer domain across pages. Only a finished sum may be narrow.
fn signed_measure_domains(value: i64, fragment: bool) {
    let term = integer_term(value);
    let count = accepts(Operation::Count, term, fragment);
    let sum = accepts(Operation::Sum, term, fragment);
    let extreme = accepts(Operation::Extreme, term, fragment);
    assert(count <==> value >= 0);
    assert(sum == !fragment);
    assert(extreme);
}

/// If the whole count fits, splitting a fragment cannot introduce an intermediate overflow.
fn two_count_pages_fit_together(held: u64, first: u64, second: u64)
    requires held + first + second <= u64::MAX,
{
    let prefix = merge_count(held, first);
    let both = merge_count(first, second);
    assert(prefix.is_some() && both.is_some());
    let split = merge_count(prefix.unwrap(), second);
    let joined = merge_count(held, both.unwrap());
    assert(split.is_some() && split == joined);
}

/// Checking the order once suffices for every group and fragment of the declared width.
fn accepted_terms_address_each_group(order: &[GroupOrder], width: (usize, usize), keys: usize, measures: usize) {
    if first_invalid(order, width.0, width.1).is_none() && matches_width(keys, measures, width) {
        assert forall|i: int| 0 <= i < order@.len() implies addresses(#[trigger] order@[i], keys, measures) by {}
    }
}

/// When the charged slots fit, the bytes returned plus the bytes kept are the whole charge.
fn a_commit_retains_the_new_slots_once(pending: u64, replaced: u64, added: u64)
    requires added <= pending + replaced <= u64::MAX,
{
    let returned = released(pending, replaced, added);
    assert(returned + added == pending + replaced);
}

}
