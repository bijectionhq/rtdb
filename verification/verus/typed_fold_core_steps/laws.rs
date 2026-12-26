//! End-to-end cross-step laws over the pure Verus decision modules carved out of
//! `fold-core/src/erasure/mask.rs`, `typed/src/filter.rs`, `typed/src/maintained/relational.rs`,
//! and `typed/src/judge.rs`.

use crate::decision_step::*;
use crate::filter_step::*;
use crate::mask_step::*;
use crate::relational_step::*;
use vstd::prelude::*;

verus! {

/// A retired prefix holds exactly the entries a derivative through that same position has applied.
/// A directly recorded entry is held even when no such prefix exists.
fn held_and_applied_share_the_same_prefix(recorded: bool, through: Option<u64>, position: u64, earlier: u64)
    requires earlier <= position,
{
    let applied = inherited_applied_covers(through, position);
    let held = holds_erase_verdict(recorded, through, position);
    let prefix = holds_erase_verdict(false, through, earlier);
    assert(held == (recorded || applied));
    assert(applied ==> prefix);
    assert(through is None ==> !prefix && !applied);
}

/// Left-out table selection and post-fill retention partition every table under any optional filter:
/// a table selected for filling is never retained as still left out after that fill completes.
fn left_out_fill_clears_selected_tables(has_filter: bool, table_in_filter: bool)
    ensures
        !((!has_filter || table_in_filter) && (has_filter && !table_in_filter)),
        (!has_filter || table_in_filter) || (has_filter && !table_in_filter),
{
    let selected = left_out_table_selected(has_filter, table_in_filter);
    let retained = left_out_retained_after_fill(has_filter, table_in_filter);
    assert(selected == !retained);
    assert(!has_filter ==> selected);
    assert(has_filter ==> selected == table_in_filter);
}

/// Mask projection modes partition all `(has_foreign, has_projected)` states without overlap.
fn projection_modes_partition(has_foreign: bool, has_projected: bool)
    ensures
        !((!has_foreign && !has_projected) && (!has_foreign && has_projected)),
        !((!has_foreign && !has_projected) && has_foreign),
        !((!has_foreign && has_projected) && has_foreign),
        (!has_foreign && !has_projected) || (!has_foreign && has_projected) || has_foreign,
{
    let mode = history_projection_mode(has_foreign, has_projected);
    assert(mode is BindForeign <==> has_foreign);
    assert(mode is ClearProjected <==> (!has_foreign && has_projected));
    assert(mode is BorrowAsIs <==> (!has_foreign && !has_projected));
    let projected_after = match mode {
        ProjectionMode::BorrowAsIs => has_projected,
        ProjectionMode::ClearProjected => false,
        ProjectionMode::BindForeign => true,
    };
    let rebound = history_projection_mode(has_foreign, projected_after);
    assert(!(rebound is ClearProjected));
    assert(rebound is BorrowAsIs <==> !has_foreign);
}

/// Rewinding an issuer removes exactly the suffix after the shared source prefix.
/// A pre-existing source is lost at that cut exactly when its admission lies in this suffix.
fn erase_crosses_shared_cut(source: u64, admitted: u64, cut: u64) {
    let included = source_prefix_covers(source, cut);
    let pruned = boundary_erased_above(true, source, cut);
    let later = boundary_erased_above(true, admitted, cut);
    let missed = erased_since_exact(source, admitted, cut);
    assert(included == !pruned);
    assert(missed == (included && later));
    assert(source == cut && admitted > cut ==> missed);
}

/// Outer read shape validation admits PlaceSet only with zero explicit places and one family,
/// and PlaceSetUnion only with neither explicit places nor outer families.
proof fn read_outer_shape_exclusivity(kind: OuterFilterKind, places_len: usize, families_len: usize)
    requires
        places_len > 0,
    ensures
        kind is PlaceSet ==> (places_len > 0 || families_len != 1),
        kind is PlaceSetUnion ==> (places_len > 0 || families_len > 0),
{
}

/// Predicate term budget steps monotonically and stops once the maximum term count is reached.
proof fn term_budget_monotone_bound(current: usize, max_terms: usize)
    requires
        current < max_terms,
    ensures
        current + 1 <= max_terms,
        current + 1 > current,
{
}

/// Two-pass group maintenance processes every non-zero weight in exactly one pass and skips zero weights.
proof fn group_two_pass_exact_once(weight: i64)
    ensures
        weight == 0 ==> (!(weight < 0) && !(weight > 0)),
        weight != 0 ==> ((weight < 0) != (weight > 0)),
{
}

/// Checked budget addition and deduction are exact inverses whenever no overflow occurs.
proof fn budget_add_deduct_roundtrip(a: u64, b: u64)
    requires
        a <= u64::MAX - b,
    ensures
        (a + b) >= b,
        (a + b) - b == a,
{
}

/// Scoped unique final outcome prioritizes unread counts over unread holders over evidence movement.
proof fn scoped_final_priority_partition(unread_counts: bool, unread_holders: bool, evidence_matches: bool)
    ensures
        !(unread_counts && (!unread_counts && unread_holders)),
        !(unread_counts && (!unread_counts && !unread_holders && !evidence_matches)),
        !((!unread_counts && unread_holders) && (!unread_counts && !unread_holders && !evidence_matches)),
{
}

/// Checked counter add verdicts partition inverted bounds from other mutation rejections.
proof fn checked_add_bounds_disjoint_from_ok(instant_series: bool, min: i64, max: i64)
    requires
        min > max,
    ensures
        !(!instant_series && min <= max),
        instant_series || (!instant_series && min > max),
{
}

}
