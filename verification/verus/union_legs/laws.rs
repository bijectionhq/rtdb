// What a union that is built from the cells of others relies on.

use crate::union_legs::{all_read, child_slot, reads, record_leg, repacked_cell, union_action, LegMap, LegPicks, LegPlan};
use vstd::prelude::*;

verus! {

fn a_changed_child_cannot_erase_a_conflict(prior: LegPlan, still_union: bool) {
    let conflict = record_leg(prior, Some(false), false, false);
    let action = union_action(conflict, still_union, true);
    assert(action is CheckOriginal);
}

fn a_nullable_value_leg_forces_repacking(still_union: bool, changed: bool) {
    let nullable = record_leg(LegPlan::KeepPositions, None, false, true);
    let action = union_action(nullable, still_union, changed);
    assert(action is Repack);
}

fn masked_and_explicit_nulls_share_one_pick(source: usize, target: usize, offset: usize, synthetic: usize, leg: usize) {
    let masked = repacked_cell(false, true, source, target, offset, synthetic, Some(leg));
    let explicit = repacked_cell(true, false, source, target, offset, synthetic, Some(leg));
    let visible = repacked_cell(false, false, source, target, offset, synthetic, None);
    assert(masked == explicit && masked == Some((leg, (synthetic, 0usize))));
    assert(visible == Some((target, (source, offset))));
}

fn repeated_picks_are_stable(first: usize, later: usize) {
    let mut position = None;
    let (a, fresh) = child_slot(&mut position, first);
    let (b, fresh_again) = child_slot(&mut position, later);
    assert(fresh && !fresh_again && a == first && b == a);
}

/// Conflicting names stay conflicting even when the next occurrence agrees with the last.
fn a_conflict_survives_later_legs(prior: LegPlan, next: Option<bool>, null_leg: bool, nullable: bool) {
    let conflict = record_leg(prior, Some(false), null_leg, nullable);
    let after = record_leg(conflict, next, null_leg, nullable);
    assert(after is ConflictingLayouts);
}

/// A separate null leg preserves positions, but a nullable value leg always needs a new mapping.
fn null_leg_and_nullable_leg() {
    let first = record_leg(LegPlan::KeepPositions, None, true, true);
    let second = record_leg(first, None, false, true);
    assert(first is KeepPositions && second is Repack);
}

/// UNION-LEGS-1. A union whose children hold the picked cells reads, row by row, the cells that were told.
fn a_new_union_reads_its_cells(cells: &[(i8, usize)], legs: usize) -> (out: Option<Vec<usize>>)
    ensures out matches Some(read) ==> read@.len() == cells@.len()
        && forall|row: int| 0 <= row < cells@.len() ==> #[trigger] read@[row] == cells@[row].1,
{
    let mut all: LegPicks<usize> = LegPicks::new(legs, cells.len());
    let mut told = 0usize;
    proof { assert(cells@.take(0) =~= Seq::empty()); }
    while told < cells.len()
        invariant told <= cells@.len(), all.holds(cells@.take(told as int)),
        decreases cells@.len() - told,
    {
        let (id, pick) = cells[told];
        if !all.push(id, pick) { return None; }
        proof { assert(cells@.take(told as int).push((id, pick)) =~= cells@.take(told + 1)); }
        told += 1;
    }
    proof { assert(cells@.take(told as int) =~= cells@); }
    let (picks, ids, offsets) = all.finish();
    let mut read: Vec<usize> = Vec::new();
    let mut row = 0usize;
    while row < cells.len()
        invariant
            row <= cells@.len(), read@.len() == row, all_read(picks@, ids@, offsets@, cells@),
            forall|at: int| 0 <= at < row ==> #[trigger] read@[at] == cells@[at].1,
        decreases cells@.len() - row,
    {
        proof { assert(reads(picks@, ids@[row as int], offsets@[row as int], cells@[row as int])); }
        read.push(picks[ids[row] as usize][offsets[row] as usize]);
        row += 1;
    }
    Some(read)
}

/// UNION-LEGS-2. A child that is taken over is the one that the cells of its leg were in.
fn a_leg_is_found_again(map: &LegMap, leg: i8) -> (out: Option<i8>)
    requires map.well(),
    ensures out == (if map.goes(leg) is Some { Some(leg) } else { None }),
{
    match map.there(leg) {
        Some(to) => map.back(to),
        None => None,
    }
}

}
