//! Composition laws for the decisions used by the six production callers.

use crate::{believed_step, equality_step, sum_step};
use crate::{encounter_step, time_step};
use crate::{top_k_step, top_rows};
use vstd::prelude::*;

verus! {

/// Candidate pruning retains exactly the closed time spans that refinement can align.
fn motions_that_meet_overlap(left: [i64; 2], right: [i64; 2])
    requires left@[0] <= left@[1], right@[0] <= right@[1],
{
    let (from, to) = time_step::intersection(left, right);
    let meet = time_step::overlaps(left, right);
    assert(meet == (from <= to));
}

fn a_paid_pair_always_has_a_slot(motions: usize, maximum: usize, index: usize) {
    let possible = encounter_step::pair_count(motions);
    let capacity = encounter_step::pair_room(possible, maximum);
    assert((index < capacity) == (index < possible && index <= maximum));
}

/// Each live source accounts for a survivor, including the batch being considered.
fn sources_stay_within_the_kept_rows(
    live: usize, prior: usize, accepted: usize, limit: usize, slot: usize, allocated: usize,
)
    requires live <= prior, prior + accepted <= limit,
{
    let fate = top_k_step::batch_fate(accepted, slot, allocated);
    if let top_k_step::BatchFate::Retain = fate {
        assert(live + 1 <= prior + accepted <= limit);
    } else {
        assert(live <= limit && accepted == 0);
    }
}

/// A full heap may still need a distinct slot for the next arrival.
fn an_admitted_heap_can_stage_one_more_source(limit: usize, keys: usize) {
    let admitted = top_rows::heap_layout(limit, keys, keys, keys);
    if admitted {
        let room = top_k_step::source_room(limit, limit);
        let slot = top_k_step::incoming_slot(None, limit);
        assert(room is Some && slot is Some);
        assert(room matches Some(n) ==> n == limit + 1);
        assert(slot matches Some(i) ==> i == limit);
    }
}

fn each_batch_precedes_the_next(base: u64, rows: u64, row: u64)
    requires row < rows,
{
    if let Some(end) = top_k_step::next_arrival(base, rows) {
        assert(base <= base + row < end);
    }
}

/// The count of contributors does not depend on how the parts of a sum are merged.
proof fn contributors_ignore_the_order_of_parts(one: u64, two: u64, three: u64)
    ensures
        sum_step::joined(sum_step::joined(one, two) as u64, three) == sum_step::joined(one, sum_step::joined(two, three) as u64),
{
}

/// A fraction that loses its zeros keeps a scale of 0 to 38.
proof fn a_narrowed_scale_stays_in_range(trailing: usize)
    ensures 0 <= 38 - sum_step::lost_zeros(trailing) <= 38,
{
}



/// Any two rows can trade places in a reduction, even when either is open.
proof fn the_settled_position_ignores_the_order_of_rows(held: u64, one: Option<u64>, two: Option<u64>)
    ensures
        believed_step::earliest(believed_step::earliest(held, believed_step::position(one)), believed_step::position(two))
            == believed_step::earliest(believed_step::earliest(held, believed_step::position(two)), believed_step::position(one)),
{
}

/// No earlier or later row can reintroduce a floor after an open row.
proof fn an_open_row_reads_the_whole_archive(inherits: bool, before: u64, after: u64)
    ensures
        believed_step::floor(inherits, Some(believed_step::earliest(
            believed_step::earliest(before, believed_step::position(None)), after))) == 0,
        believed_step::floor(true, Some(before)) == 0,
{
}

/// A fresh slot is always an anchor: it emitted nothing, and its evidence is that of no row.
proof fn a_fresh_slot_is_anchored(ordinal: usize, slots: usize, limit: usize, has_run: bool)
    requires ordinal < slots,
    ensures equality_step::anchored((ordinal, slots), 0, 0, limit, has_run, (true, true)),
{
}

/// The replay of an anchored position asks for no more rows than one page holds.
proof fn a_replay_fits_one_page(at: (usize, usize), skip: usize, emitted: usize, limit: usize, has_run: bool, chains: (bool, bool), room: usize)
    requires equality_step::anchored(at, skip, emitted, limit, has_run, chains), skip > 0,
    ensures equality_step::limit_of(skip, false, room) <= limit,
{
}



}
