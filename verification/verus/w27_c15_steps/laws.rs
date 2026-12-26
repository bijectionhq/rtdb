//! Composition laws for credential binding, operator coverage, recovery, cancellation, trimming and S3.

use crate::{assembly_step, cancel_step, operator_cases_step, prefix_step, source_step, trim_basis_step};
use vstd::prelude::*;

verus! {

proof fn the_session_and_expiry_travel_together<T, L>(id: T, secret: T, token: Option<T>, end: Option<i64>, life: L)
    ensures
        source_step::bound(source_step::material(id, secret, token), (end, life)).keys.session_token == token,
        source_step::bound(source_step::material(id, secret, token), (end, life)).expires_at == end,
        source_step::bound(source_step::material(id, secret, token), (end, life)).lifetime == life,
{
}

proof fn the_ordered_count_uses_a_numeric_index()
    ensures
        !operator_cases_step::textual(operator_cases_step::indexed_by(operator_cases_step::Index::Ordered)),
        operator_cases_step::textual(operator_cases_step::indexed_by(operator_cases_step::Index::Text)),
        operator_cases_step::indexed_by(operator_cases_step::Index::Ordered) != operator_cases_step::Field::Unindexed,
{
}

proof fn buckets_check_the_interval_used_by_holders<T>(periods: assembly_step::Periods<T>)
    ensures
        assembly_step::cadence(periods).1 == assembly_step::shipping(periods),
        assembly_step::cadence(periods).0 == assembly_step::lifecycle(periods),
{
}

proof fn the_completing_cut_counts_exactly_the_previous_waits(waits: usize)
    requires waits < usize::MAX,
    ensures cancel_step::remaining(cancel_step::successor(waits) as usize) == waits,
{
}

proof fn intersecting_prefixes_preserves_the_inclusive_boundary(asked: u64, held: u64)
    ensures trim_basis_step::meet(trim_basis_step::retained(asked), trim_basis_step::retained(held))
        == trim_basis_step::retained(trim_basis_step::allowed(asked, held)),
{
}

proof fn a_second_trim_cannot_extend_the_first(asked: u64, first: u64, second: u64)
    ensures trim_basis_step::allowed(trim_basis_step::allowed(asked, first), second)
        == trim_basis_step::allowed(asked, trim_basis_step::allowed(first, second)),
{
}

proof fn a_parsed_bucket_prefix_precedes_the_root<B, R, E>(base: B, root: R)
    ensures
        prefix_step::validated::<B, E>(Ok(base)) == Ok(Some(base)),
        prefix_step::composition(Some(base), Some(root)) == prefix_step::Prefix::Join(base, root),
{
}

}
