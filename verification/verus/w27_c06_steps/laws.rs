//! Laws that join the production decisions of the six callers.

use crate::{batch_step, otlp_step, probe_step, table_versions_step};
use vstd::prelude::*;

verus! {

/// A full request of points without names or tags stays far below two mebibytes, its encoding included.
proof fn a_full_request_is_small()
    ensures 2 * (otlp_step::based(0) + batch_step::points() * otlp_step::with_row(0, 0)) <= 2_097_152,
{
}

/// No position is probed twice.
proof fn positions_rise(order: Seq<usize>, one: int, other: int)
    requires probe_step::numbered(order), 0 <= one < other < order.len(),
    ensures order[one] < order[other],
{
}

/// A named cut includes genesis and stays fixed even after another decision.
fn a_selected_cut_is_stable(cut: u64, head: u64, later: u64) {
    let first = table_versions_step::checked_version(Some(cut), head);
    let next = table_versions_step::checked_version(Some(first), later);
    assert(first == cut && next == cut);
}

/// Changing the head affects exactly the expectations that did not name their cut.
fn only_an_implicit_cut_tracks_the_head(asked: Option<u64>, head: u64, later: u64) {
    let before = table_versions_step::checked_version(asked, head);
    let after = table_versions_step::checked_version(asked, later);
    assert((before != after) == (asked is None && head != later));
}

}
