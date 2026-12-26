//! Consequences of composing the decisions made by the production callers.

use crate::{
    home_archive_step as home, json_input_step as json, placed_caller_step as caller,
    purge_step as purge, registers_step as registers, transaction_documents_step as documents,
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

proof fn a_single_position_exhausts_both_searches(at: u64)
    ensures
        home::range(at, at) == Some((at, at)),
        home::midpoint(at, at) == at,
        home::left(at, at) is None,
        home::right(at, at) is None,
{
}

proof fn neither_search_revisits_the_pivot(low: u64, high: u64, pivot: u64)
    requires low <= high, pivot == home::midpoint(low, high),
    ensures
        low <= pivot <= high,
        home::left(low, pivot) matches Some(bounds) ==> bounds.0 == low && bounds.1 < pivot,
        home::right(pivot, high) matches Some(bounds) ==> pivot < bounds.0 && bounds.1 == high,
{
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
    requires caller::allowed(None, cell_wide),
    ensures cell_wide && !caller::exclusive(None),
{
}

proof fn an_exclusive_pool_is_covered(only: Option<bool>, cell_wide: bool)
    requires caller::exclusive(only),
    ensures caller::allowed(only, cell_wide),
{
}

proof fn every_tag_byte_has_two_lowercase_hex_digits(byte: u8, pair: (u8, u8))
    requires registers::encoding(byte, pair),
    ensures
        48 <= pair.0 <= 57 || 97 <= pair.0 <= 102,
        48 <= pair.1 <= 57 || 97 <= pair.1 <= 102,
{
}

}
