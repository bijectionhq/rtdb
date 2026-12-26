//! Consequences of composing the production steps.

use crate::{
    ranked_layout_step as framing, renewal_step as renewal, standardize_step as geometry,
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

proof fn one_current_epoch_per_constraint(current: Option<u64>, first: u64, second: u64)
    requires tally::active(current, first), tally::active(current, second),
    ensures first == second,
{
}

proof fn reintroduced_tables_recount(indexes: bool, ranked: bool, rules: usize)
    requires rules > 0,
    ensures tally::rebuild(rules, false), !tally::same_indexes(true, indexes, ranked),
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

proof fn ranked_and_distance_tags_are_disjoint(vector: bool, fused: bool)
    ensures framing::nearest(vector) < framing::ranked(fused),
{
}

proof fn origin_is_one_based(staged: bool)
    ensures framing::provenance(staged) == framing::bit(staged) + 1,
{
}

proof fn orientation_is_stable(index: usize, ccw: bool)
    ensures !geometry::reverse(index, if geometry::reverse(index, ccw) { !ccw } else { ccw }),
{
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
