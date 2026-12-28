//! Composition of the production decisions at the six caller boundaries.

use crate::{ggm_step, login_step, query_cpu_step, read_token_step, spatial_step, vectorized_join_step};
use vstd::prelude::*;

verus! {

proof fn bearer_cannot_skip_listener<T, E>(issuer: Option<T>, refusal: E)
    ensures
        login_step::bearer_decision(Err(refusal), issuer) == login_step::BearerRoute::Refused(refusal),
        login_step::bearer_decision::<T, E>(Ok(()), issuer) is Check <==> issuer is Some,
{
}

proof fn admitting_a_build_preserves_row_numbers(boolean: bool, uniform: bool, rows: usize, row: usize)
    requires vectorized_join_step::buildable(boolean, uniform, rows), row < rows,
    ensures
        (row as u32) as int == row,
        vectorized_join_step::link(Some(row), row) == vectorized_join_step::Link::Start(1),
        vectorized_join_step::link(None, row) == vectorized_join_step::Link::Start(0),
{
}

proof fn a_duplicate_extends_the_original_head(head: usize, row: usize)
    requires head < row,
    ensures vectorized_join_step::link(Some(head), row) == vectorized_join_step::Link::Extend(head),
{
}

/// When the hash search selects the same head as a flat key lookup, both indexes extend that row.
fn both_join_indexes_keep_the_original_head(head: usize, row: usize, hash: u32) {
    if head < row {
        let hashed = vectorized_join_step::hash_chain::<u32>(Ok(head), hash, row);
        let flat = vectorized_join_step::row_link(Some(head), row);
        assert(hashed == vectorized_join_step::HashChain::Extend(head));
        assert(flat == vectorized_join_step::Link::Extend(head));
    }
}

proof fn spatial_catalog_agrees_with_dispatch(distance: bool, bounds: usize)
    ensures
        (spatial_step::min_args(distance) <= 2 <= spatial_step::max_args(distance)) <==> distance,
        spatial_step::accepts(distance, bounds) <==>
            spatial_step::min_args(distance) <= 3 + bounds <= spatial_step::max_args(distance),
{
}

proof fn the_lower_bound_is_exclusive()
    ensures
        spatial_step::accepts(true, 2),
        !spatial_step::accepts(false, 2),
        !spatial_step::past(Some(false)),
        spatial_step::past(None),
{
}

proof fn a_charge_never_reopens_a_spent_window(used: u64, elapsed: u64, limit: u64)
    requires query_cpu_step::spent(used as int, limit),
    ensures query_cpu_step::spent(query_cpu_step::charged(used, elapsed), limit),
{
}

proof fn charging_measured_time_reaches_the_end(start: u64, end: u64, delta: u64)
    requires query_cpu_step::difference(start, end) == Some(delta),
    ensures query_cpu_step::charged(start, delta) == end,
{
}

proof fn framing_preserves_the_payload_limit(bytes: usize, limit: usize, overhead: usize)
    ensures read_token_step::fits(bytes, limit) <==>
        read_token_step::framed(bytes as int, overhead as int) <= read_token_step::framed(limit as int, overhead as int),
{
}

proof fn puncturing_retains_the_other_child(prefix: u64, bit: u64)
    requires bit <= 1,
    ensures
        ggm_step::sibling(ggm_step::sibling(bit)) == bit,
        ggm_step::child_prefix(prefix, bit == 1) != ggm_step::child_prefix(prefix, ggm_step::sibling(bit) == 1),
{
}

proof fn cached_objects_have_a_bucket(object: u32)
    ensures ggm_step::bucket_of(object) < 256 <==> object < 4096,
{
}

}
