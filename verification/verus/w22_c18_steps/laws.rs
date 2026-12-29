//! Consequences of composing the decisions made by the production callers.

use crate::{
    seal_archive_step as archive, json_input_step as json, pool_ceiling_step as ceiling,
    purge_step as purge, transaction_documents_step as documents,
};
use vstd::prelude::*;

verus! {

proof fn replica_requires_all_reviews(complete: bool, judged: bool, retired: bool, logged: bool)
    requires purge::recovered(purge::closed(complete, judged, retired), logged),
    ensures complete && judged && retired && logged,
{
}

proof fn coverage_never_changes_the_issuer_position(erased: u64, member_end: u64)
    requires member_end > erased,
    ensures purge::source(None, erased) < member_end,
{
}

fn a_single_position_exhausts_both_searches(at: u64)
{
    let included = archive::include_pack(at, at);
    let high = archive::search_end(at, at);
    assert(included && high == at);
    let pivot = archive::midpoint(at, high);
    let left = archive::search_left(at, pivot);
    let right = archive::search_right(pivot);
    assert(pivot == at);
    assert(left is None);
    assert(right matches Some(next) ==> next > high);
}

fn neither_search_revisits_the_pivot(low: u64, high: u64)
    requires low <= high,
{
    let pivot = archive::midpoint(low, high);
    let left = archive::search_left(low, pivot);
    let right = archive::search_right(pivot);
    assert(low <= pivot <= high);
    assert(left matches Some(last) ==> low <= last < pivot);
    assert(right matches Some(next) ==> pivot < next);
    assert(low < pivot ==> left is Some);
    assert(pivot < high ==> right is Some);
}

proof fn separators_cannot_start_packed_numbers(byte: u8, marked: bool, digits: usize)
    requires json::skipped(byte),
    ensures !json::floating(json::begins_number(byte), marked, digits),
{
}

proof fn extending_a_scan_keeps_both_intervals(lower: i64, upper: i64, start: i64, end: i64)
    requires lower < upper, start < end,
    ensures
        documents::envelope(lower, upper, start, end).0 <= lower,
        documents::envelope(lower, upper, start, end).0 <= start,
        documents::crosses(Some(documents::envelope(lower, upper, start, end).1), lower),
        documents::crosses(Some(documents::envelope(lower, upper, start, end).1), start),
{
}

proof fn an_unlistable_pool_requires_cell_wide_access(cell_wide: bool)
    requires ceiling::allowed(None, cell_wide),
    ensures cell_wide && !ceiling::exclusive(None),
{
}

proof fn an_exclusive_pool_is_covered(only: Option<bool>, cell_wide: bool)
    requires ceiling::exclusive(only),
    ensures ceiling::allowed(only, cell_wide),
{
}

}
