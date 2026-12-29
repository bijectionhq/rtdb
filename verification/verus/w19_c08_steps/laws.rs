//! Composition laws for the decisions used by the six production callers.

use crate::{arena_step, grouped_step, ordered_step, owner_step, refused_open_step, work_step};
use crate::work_step::{Receipt, Requirement};
use vstd::prelude::*;

verus! {

/// Repeating an arm or adding a later row cannot wake a stuck sweep early.
/// A new earliest deadline clears the pause and survives subsequent later arms.
fn expiry_pause_follows_the_earliest_deadline(at: i64, other: i64, wake: u64) {
    let first = owner_step::arm(Some(at), Some(wake), other);
    let repeated = owner_step::arm(first.0, first.1, at);
    assert(first == repeated);
    assert(other >= at ==> repeated == (Some(at), Some(wake)));
    assert(other < at ==> repeated == (Some(other), None));
}

/// Both ordered executors walk the same keys, but a group count and a seek cannot exchange plans.
fn an_executor_walks_one_kind_of_keys(ordered: bool, primary: bool, whole: bool, count: bool) {
    let rows = work_step::permits_access(Requirement::IndexRows, ordered, primary, whole);
    let counts = work_step::permits_access(Requirement::IndexCount, ordered, primary, whole);
    let row_plan = work_step::permits_strategy(Requirement::IndexRows, count, !count, false, false, false);
    let count_plan = work_step::permits_strategy(Requirement::IndexCount, count, !count, false, false, false);
    assert(rows == ordered && counts == rows);
    assert(row_plan != count_plan && count_plan == count);
}

/// Approximation and exact fallback are both legal only for fused or joined distance rankings.
fn only_mixed_rankings_go_both_ways(join: bool, distance: bool, fused: bool, approx: bool, vector: bool)
    requires !(approx && vector),
{
    let approximate = work_step::precision(false, false, join, distance, fused, approx, vector);
    let fallback = work_step::precision(true, true, join, distance, fused, approx, vector);
    assert((approximate && fallback) == (fused || (join && distance)));
}

fn rows_add_up(left: u64, right: u64, total: u64, probes: u64) {
    let valid = work_step::joined_step(work_step::SPATIAL, work_step::TYPED_PAGES, left, right, total, probes);
    assert(valid ==> left + right == total && total >= left && total >= right);
}

fn rows_were_probed(left: u64, right: u64, total: u64) {
    let valid = work_step::joined_step(work_step::SPATIAL, work_step::TYPED_PAGES, left, right, total, 0);
    assert(valid == (right == 0 && total == left));
}

fn a_checked_plan_cannot_be_a_refusal(plan: Option<u64>, access: i32) {
    let decision = work_step::receipt(true, plan);
    let refused = work_step::refused_access_step(access, false, plan.is_some(), false, 0, 0, (false, false));
    assert((refused == Some(access)) == (decision is Missing));
    if let Receipt::Check(id) = decision {
        assert(refused is None && plan == Some(id));
    }
}

/// Every value of an arena starts at an address in which no bit of its mask is set.
proof fn a_place_is_aligned(address: u64, mask: u64)
    requires address + mask <= u64::MAX,
    ensures (arena_step::moved_up(address as int, mask as int) as u64) & mask == 0,
{
    let top = (address + mask) as u64;
    assert(top & mask <= top) by (bit_vector);
    assert(sub(top, top & mask) & mask == 0) by (bit_vector);
    assert(arena_step::moved_up(address as int, mask as int) as u64 == sub(top, top & mask));
}

/// A value starts behind the bytes that are in use, so no two values of a chunk overlap.
proof fn a_value_lies_behind_the_used_bytes(base: usize, used: usize, mask: usize, size: usize, capacity: usize)
    requires arena_step::placed(base as int, used as int, mask as int, size as int, capacity as int) is Some,
    ensures arena_step::placed(base as int, used as int, mask as int, size as int, capacity as int)->Some_0.0 >= used,
{
    let top = (base + used + mask) as u64;
    let low = mask as u64;
    assert(top & low <= low) by (bit_vector);
}

/// Skipping the bump changes no payload count and supplies a nonzero, aligned address.
fn a_layout_without_storage_keeps_its_alignment_and_count(size: usize, align: usize, total: usize)
    requires align > 0,
{
    let address = arena_step::empty_address(size, align);
    let counted = arena_step::counted(total, size);
    if let Some(ptr) = address {
        assert(ptr > 0 && ptr == align);
        assert(counted == total);
    } else {
        assert(size > 0);
        assert(total < usize::MAX ==> counted > total);
    }
}

/// A smaller retry still fits the value at any base spanning the returned allocation.
fn a_smaller_chunk_still_fits(base: usize, size: usize, align: usize, planned: usize, refused: bool)
    requires align > 0, base + size + align <= usize::MAX,
{
    let minimum = arena_step::needed(size, align);
    assert(minimum is Some);
    if let Some(needed) = minimum {
        let wanted = arena_step::wanted(planned, needed);
        let next = arena_step::retry_size(refused, wanted, needed);
        assert((next is Some) == (refused && planned > size + align));
        if let Some(retry) = next {
            let place = arena_step::place(base, 0, align - 1, size, retry);
            assert(place is Some);
        }
    }
}

/// The timer fires exactly when the sweep finds its entry due.
proof fn the_timer_fires_when_the_sweep_is_due(now: int, at: int)
    ensures owner_step::micros_between(now, at) == 0 <==> owner_step::due_at(at, now),
{
}

/// A sweep never waits for keepers whose clock is not behind the local one.
proof fn keepers_ahead_hold_nothing_back(next: Option<i64>, through: i64, now: i64)
    requires now <= through,
    ensures !owner_step::held_back(next, through, now),
{
}

/// A walk that goes on from one key came from one key.
proof fn a_walk_goes_on_from_one_key(one: Seq<u8>, other: Seq<u8>)
    requires owner_step::next_key(one) == owner_step::next_key(other),
    ensures one == other,
{
    assert(one =~= owner_step::next_key(one).drop_last());
    assert(other =~= owner_step::next_key(other).drop_last());
}



/// One entry more costs its own bytes.
proof fn one_entry_adds_its_bytes(count: int, entry: int)
    ensures grouped_step::entries_bytes(count + 1, entry) == grouped_step::entries_bytes(count, entry) + entry,
{
    assert((count + 1) * entry == count * entry + entry) by (nonlinear_arith);
}

/// Each input changes the count of its group.
proof fn an_input_changes_the_count(count: i64)
    ensures grouped_step::count_after(count) != count, i64::MIN <= grouped_step::count_after(count) <= i64::MAX,
{
}

/// There is one specification of the current version.
proof fn the_current_specification_is_one(one: Seq<u8>, other: Seq<u8>)
    requires ordered_step::current(one), ordered_step::current(other),
    ensures one == other,
{
    assert(one =~= other);
}

/// A trouble that was long enough to be told is told as long as it lasts.
proof fn a_told_trouble_stays_told(says: refused_open_step::Says, early: u128, late: u128, within: u128)
    requires early <= late, refused_open_step::told(says, Some(early), within),
    ensures refused_open_step::told(says, Some(late), within),
{
}

}
