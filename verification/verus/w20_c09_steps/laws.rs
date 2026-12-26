//! Composition laws for the decisions used by the six production callers.

use crate::{believed_step, equality_step, sum_step};
use crate::{encounter_step, time_step};
use crate::{top_k_step, top_rows};
use crate::{change_step, page_end::{FeedStop, GroupStep, before_stop, group_step}};
use vstd::prelude::*;

verus! {

fn a_page_never_goes_on_past_its_stop(
    stop: FeedStop, last: u64, next: u64, writes: usize, unrestricted: bool, limit: usize,
) {
    let prior = before_stop(Some(stop), last);
    let candidate = before_stop(Some(stop), next);
    let step = group_step(writes, unrestricted, limit, limit);
    if prior && candidate && matches!(step, GroupStep::Resume) {
        let forward = change_step::resumes_at(false, Some(next), Some(last), true);
        let backward = change_step::resumes_at(true, Some(next), Some(last), true);
        assert(forward == Some(last) && backward == Some(next));
        assert(last < stop.at && next < stop.at && (writes > 0 || unrestricted));
    }
}

fn the_first_erase_ignores_the_order_of_tables(first: Option<u64>, a: u64, b: u64) {
    let one = change_step::earliest(first, a);
    let two = change_step::earliest(first, b);
    let ab = change_step::earliest(Some(one), b);
    let ba = change_step::earliest(Some(two), a);
    assert(ab == ba);
    let stops = change_step::is_past(Some(ab), a);
    assert(stops);
}

fn an_image_is_shown_before_the_drop(
    reads_table: bool, starts_empty: bool, written: u64, at: u64, same_table: bool, put: bool,
) {
    let notice = change_step::told_of_drop(reads_table, starts_empty);
    let before = change_step::before_drop(written, at);
    let image = change_step::put_for_table(same_table, put);
    let limit = change_step::image_limit(at, at, at, Some(written));
    assert(before ==> written <= limit < at);
    assert(!before ==> limit == at);
    assert((notice is CheckEarlierPuts && before && image)
        == (reads_table && starts_empty && written < at && same_table && put));
}

fn both_poles_admit_exactly_the_geodesic_radii(radius: u64) {
    let geodesic = encounter_step::admits_radius(radius);
    let north = encounter_step::admits_metric(4636033603912859648, radius);
    let south = encounter_step::admits_metric(13859405640767635456, radius);
    assert(north == geodesic && south == geodesic);
}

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

/// At any paid prefix, the first excess hit fills the reservation.
/// A second box for the same pair cannot spend another slot or change the verdict.
fn the_first_excess_pair_uses_the_last_slot(
    prefix: Vec<(usize, usize)>, possible: usize, maximum: usize,
    left: time_step::Visit, right: time_step::Visit, prior: usize,
)
    requires
        prefix@.len() < possible,
        prefix@.len() <= maximum,
        time_step::eligible(left, right, prior),
{
    let room = encounter_step::pair_room(possible, maximum);
    let ghost before = prefix@;
    let mut selected = prefix;
    let mut seen = prior;
    let refused = time_step::record_pair(left, right, &mut seen, &mut selected, maximum);
    assert(selected@ == before.push((left.index, right.index)));
    assert(selected@.len() <= room);
    assert(refused == (before.len() == maximum));
    assert(refused ==> selected@.len() == room);
    let repeated = time_step::record_pair(left, right, &mut seen, &mut selected, maximum);
    assert(repeated == refused);
    assert(selected@ == before.push((left.index, right.index)));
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

/// Sign extension and a single narrowing preserve even the endpoints of the signed domain.
fn an_integer_survives_the_coefficient_width(value: i128) {
    let extended = sum_step::wide_integer(value);
    let restored = sum_step::read_integer(extended);
    assert(((((((value as u128) >> 64u128) as u64) as u128) << 64u128)
        | (value as u64) as u128) as i128 == value) by (bit_vector);
    assert(restored == Some(value));
}

fn a_merged_sum_is_empty_exactly_when_both_parts_are_empty(left: u64, right: u64) {
    let count = sum_step::contributors_of(left, right);
    let empty = sum_step::no_contributors(count);
    assert(empty == (left == 0 && right == 0));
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
