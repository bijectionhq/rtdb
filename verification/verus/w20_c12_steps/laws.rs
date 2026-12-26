//! Consequences of composing the production steps.

use crate::{
    layout_step::{self, Shape}, renewal_step as renewal, standardize_step as geometry,
    system_column_step as column, tally_step as tally, typed_columns_step as history,
};
use vstd::prelude::*;

verus! {

fn lower_cuts_reuse_the_same_history(held: u64, read: u64, at: u64) -> (out: (bool, bool))
    requires held >= read,
    ensures out.0 && !out.1,
{
    let needed = history::bounded(read, Some(at));
    (history::covers(held, needed), history::replace_history(Some(held), needed))
}

fn no_later_cap_hides_a_definition(position: u64, through: u64, set: Option<i64>, at: i64, later: i64)
    -> (out: (bool, bool))
    requires at <= later,
    ensures out.0 ==> out.1,
{
    (history::reached(position, set, through, Some(at)), history::reached(position, set, through, Some(later)))
}

/// Unknown counts and lookup failures take precedence over a numerical refusal on an increase.
fn unplaced_rows_block_raises_first(raised: bool, unknown: Result<bool, u8>, n: u64, limit: u64) {
    let unplaced = || -> (r: Result<bool, u8>) ensures r == unknown { unknown };
    let count = || -> (v: u64) ensures v == n { n };
    let result = tally::capacity(raised, unplaced, count, limit);
    let measured = if n > limit { tally::Capacity::Exceeded } else { tally::Capacity::Fits };
    assert(result == if raised {
        match unknown {
            Err(error) => Err::<tally::Capacity, u8>(error),
            Ok(true) => Ok::<tally::Capacity, u8>(tally::Capacity::Unknown),
            Ok(false) => Ok::<tally::Capacity, u8>(measured),
        }
    } else { Ok::<tally::Capacity, u8>(measured) });
}

fn changing_an_unplaced_segment_never_loses_the_increment(changed: bool, read: Result<u64, u8>) {
    let increment = || -> (r: Result<u64, u8>) ensures r == read { read };
    let debt = tally::unplaced_debt(changed, increment);
    assert(debt == if changed {
        match read {
            Err(reason) => Err::<Option<u64>, u8>(reason),
            Ok(count) => Ok::<Option<u64>, u8>(Some(count)),
        }
    } else { Ok::<Option<u64>, u8>(None) });
}

/// Reading the unplaced tally cannot erase a failed group lookup or admit a failed raise.
fn a_raise_needs_both_readings(held: Result<u64, u8>, unplaced: Result<(), u8>) {
    let (read, raised) = tally::prepare_merge(held, Some(unplaced));
    match unplaced {
        Ok(()) => assert(raised && read == held),
        Err(error) => assert(!raised && read == Err::<u64, u8>(error)),
    }
    let (removal, marked) = tally::prepare_merge(held, None);
    assert(!marked && removal == held);
}

fn fixed_counts_survive_the_last_instant(at: i64, last: i64) {
    let fixed = tally::counting(Some(at), last, last);
    let sweep = tally::counting(None, last, last);
    assert(fixed == tally::Counting::Fixed(at) && sweep is Empty);
}

proof fn one_current_epoch_per_constraint(current: Option<u64>, first: u64, second: u64)
    requires tally::active(current, first), tally::active(current, second),
    ensures first == second,
{
}

fn a_prior_drop_or_either_changed_index_requires_measurement(dropped: bool, ordered: bool, ranked: bool) {
    let same = tally::indexes_unchanged(dropped, ordered, ranked);
    let unchanged = || -> (r: bool) ensures r == same { same };
    let work = tally::index_action(true, false, unchanged);
    assert((work is Measure) <==> (dropped || !ordered || !ranked));
}

proof fn reintroduced_tables_recount(indexes: bool, ranked: bool, rules: usize)
    requires rules > 0,
    ensures tally::count_declared_spec(rules, false), !tally::indexes_unchanged_spec(true, indexes, ranked),
{
}

proof fn bounds_belong_to_their_period(axis: column::Period)
    ensures
        column::axis_of(column::classified(column::endpoints(axis).0)) == Some(axis),
        column::axis_of(column::classified(column::endpoints(axis).1)) == Some(axis),
{
    match axis {
        column::Period::Valid => {}
        column::Period::System => {}
    }
}

proof fn writable_columns_are_addressable(c: column::SystemColumn)
    requires column::writable(column::classified(c)) != column::DmlAdmissibility::Forbidden,
    ensures column::access(column::classified(c)) != column::Addressability::Internal,
{
}

fn ranked_and_distance_tags_are_disjoint(vector: bool, fused: bool) -> (tags: (u8, u8, u8, u8))
    ensures
        tags.0 < tags.1 < tags.2 < tags.3,
        tags.0 == (if vector { 2u8 } else { 1u8 }),
        tags.1 == (if fused { 4u8 } else { 3u8 }),
        tags.2 == 5 && tags.3 == 6,
{
    let distance = layout_step::snapshot_tag(if vector { Shape::Vector } else { Shape::Spatial });
    let ranking = layout_step::snapshot_tag(if fused { Shape::Fused } else { Shape::Text });
    let left = layout_step::snapshot_tag(Shape::JoinedLeft);
    let joined = layout_step::snapshot_tag(Shape::Joined);
    (distance, ranking, left, joined)
}

fn origin_is_one_based(staged: bool) -> (tags: (u8, u8))
    ensures tags.0 == tags.1 + 1, tags.1 == (if staged { 1u8 } else { 0u8 }),
{
    (layout_step::origin_tag(!staged), layout_step::bool_tag(staged))
}

proof fn orientation_is_stable(index: usize, ccw: bool)
    ensures !geometry::reverse(index, if geometry::reverse(index, ccw) { !ccw } else { ccw }),
{
}

fn normalization_keeps_component_costs_on_an_empty_shape(components: usize, retained: usize) {
    let input = geometry::log_input(0);
    assert(input == 1);
    let factor = geometry::scan_factor(0);
    let steps = geometry::scan_steps(0, factor, components);
    let bytes = geometry::workspace_bytes(retained, 0, components);
    assert(steps == components);
    assert(bytes >= geometry::clamped(256 * components));
    assert(bytes >= geometry::clamped(8 * retained));
}

proof fn incremental_charges_saturate_once(base: nat, extra: nat)
    ensures geometry::clamped(geometry::clamped(base as int) + extra) == geometry::clamped((base + extra) as int),
{
}

proof fn a_retry_fits_inside_the_publication_window()
    ensures 0 < renewal::delay(false) < renewal::delay(true),
        renewal::delay(true) + renewal::delay(false) < renewal::margin(),
{
}

proof fn failed_renewals_cannot_advance_the_end(end: u64)
    ensures renewal::acknowledged(end, false) is None,
        renewal::acknowledged(end, true) == Some(end),
{
}

}
