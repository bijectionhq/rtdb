//! Composition laws for the decisions used by the five production callers.

use crate::{execute_step, lineage_secrets_step, mutation_encoding_step, optimize_step, seal_archive_step};
use vstd::prelude::*;

verus! {

proof fn unconfined_answer_needs_an_explicit_cut(parallelism: u32, requested: bool)
    ensures
        execute_step::partitioned(requested, execute_step::slices(false, parallelism), false) == requested,
        !execute_step::partitioned(requested, execute_step::slices(true, parallelism), true),
{
}

proof fn document_run_routes_are_disjoint(start: usize, end: usize)
    requires start < end,
    ensures
        mutation_encoding_step::singleton(start, end) <==> !mutation_encoding_step::batchable(start, end),
{
}

proof fn local_birth_has_no_founder_lease(database: u128, parent: u128)
    requires lineage_secrets_step::local_birth(database, parent),
    ensures !lineage_secrets_step::leased(database, parent),
{
}

proof fn direct_build_follows_rank(left: Option<u64>, right: Option<u64>)
    ensures
        optimize_step::preferred(left, right) <==> (
            (!optimize_step::rank_of(left).0 && optimize_step::rank_of(right).0)
            || (optimize_step::rank_of(left).0 == optimize_step::rank_of(right).0
                && optimize_step::rank_of(left).1 <= optimize_step::rank_of(right).1)
        ),
{
    match (left, right) {
        (None, None) => {},
        (None, Some(_)) => {},
        (Some(_), None) => {},
        (Some(_), Some(_)) => {},
    }
}

proof fn included_pack_has_a_searchable_end(first: u64, last: u64, through: u64)
    requires first <= last, seal_archive_step::starts_by(first, through),
    ensures
        seal_archive_step::starts_by(first, seal_archive_step::clipped(last, through)),
        seal_archive_step::clipped(last, through) <= last,
        seal_archive_step::clipped(last, through) <= through,
{
}

}
