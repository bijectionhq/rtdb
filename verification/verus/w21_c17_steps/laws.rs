//! Composition laws for bound pages, census decisions, change images, joins, lists and erase evidence.

use crate::{bound_seed_step, changes_step, fence_rebuild_step, layout_step, temporal_join_step, text_erase_step};
use vstd::prelude::*;

verus! {

proof fn full_pages_advance_without_finishing(size: usize)
    requires size > 0,
    ensures bound_seed_step::settled(true, bound_seed_step::boundary(size, size)) == Some(false),
{
}

proof fn only_applied_short_pages_finish(rows: usize, limit: usize, applied: bool)
    requires rows < limit,
    ensures
        (bound_seed_step::settled(applied, bound_seed_step::boundary(rows, limit)) == Some(true))
            <==> applied,
{
}

/// M59. A positive epoch sent to the operator can be submitted unchanged with a hold decision.
fn census_epoch_round_trip(epoch: Option<u64>, decision: bool) {
    let wire = fence_rebuild_step::member_epoch(epoch);
    let admitted = fence_rebuild_step::valid_drop(wire, decision);
    assert(admitted <==> (decision == (epoch is Some && epoch->0 > 0)));
    assert(admitted && decision ==> epoch == Some(wire));
    assert(admitted && !decision ==> wire == 0);
}

proof fn frozen_epoch_pairs_with_one_decision(epoch: u64, decision: bool)
    requires epoch > 0,
    ensures
        fence_rebuild_step::paired(fence_rebuild_step::reported_epoch(Some(epoch)), decision) == decision,
        fence_rebuild_step::paired(fence_rebuild_step::reported_epoch(None), decision) == !decision,
{
}

proof fn a_workspace_that_fits_also_funds_its_fields(held: usize, name: usize, value: usize)
    requires changes_step::bounded(4 * (held as int + name as int + value as int)) is Some,
    ensures
        changes_step::bounded(held as int + name as int + value as int) is Some,
        changes_step::bounded(name as int + value as int) is Some,
{
}

proof fn a_larger_schema_cannot_restore_an_overflow(arrays: usize, small: usize, large: usize)
    requires small <= large, changes_step::bounded(arrays as int + small as int) is None,
    ensures changes_step::bounded(arrays as int + large as int) is None,
{
}

proof fn an_exclusive_end_and_an_asof_tie(t: i64)
    ensures
        temporal_join_step::expired(Some(t), t),
        temporal_join_step::consumed(t, t, false),
        !temporal_join_step::consumed(t, t, true),
{
}

proof fn nearest_keeps_the_predecessor_at_equal_distance(a: usize, b: usize, distance: u64)
    requires a < b,
    ensures temporal_join_step::closest((a, distance), (b, distance)) == a,
{
}

proof fn captured_only_through_a_list_preserves_metadata(metadata: usize, lendable: bool)
    ensures
        layout_step::captured(false, false, layout_step::nested_child(metadata, lendable))
            <==> (metadata == 0 && lendable),
{
}

proof fn list_nullability_is_transitive(parent: bool, child: bool, values: bool)
    requires layout_step::compatible(parent, child), layout_step::compatible(child, values),
    ensures layout_step::compatible(parent, values),
{
}

fn published_counts_precede_the_written_erase(version: u64, clock: i64, count: i128, from: u64, through: u64) {
    if text_erase_step::valid_cut(version, clock) {
        let (at, time) = text_erase_step::wire_cut(version, clock);
        let accepted = text_erase_step::valid_sample(count, from, through, version);
        assert(at == Some(version) && time == Some(clock));
        assert(accepted <==> (count > 0 && from <= through && through < at->0));
        assert(accepted ==> from < version && clock < i64::MAX);
    }
}

fn an_admitted_source_has_a_named_place(labels: Option<usize>, source: bool) {
    let accepted = text_erase_step::valid_place(labels, source);
    let covered = text_erase_step::covers_section(labels);
    assert(accepted ==> covered);
    assert(source ==> accepted == covered);
    assert(labels == Some(0usize) ==> accepted == source);
}

proof fn a_wire_revision_identifies_its_reader(written: u32, expected: u32)
    ensures
        text_erase_step::accepts(text_erase_step::encoded_revision(written), expected)
            <==> (written == expected),
{
}

proof fn a_source_only_place_stays_covered_until_it_leaves(leaves: bool)
    ensures
        text_erase_step::named(if text_erase_step::retains(leaves) { Some(0usize) } else { None })
            <==> !leaves,
{
}

}
