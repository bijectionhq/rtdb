//! Composition laws for the decisions used by the six production callers.

use crate::bound_merge_step as merge;
use crate::bound_tie::{Head, Turn, covers};
use crate::carry_step::{held_after, shown_after};
use crate::counter_step as counter;
use crate::head_access_step as archive;
use crate::lru_step as lru;
use crate::rollover_step::{closed, step_at};
use vstd::prelude::*;

verus! {

/// The close ends a meter: no later poll and no second close changes it.
proof fn a_closed_meter_stands_for_good(position: i64, now: i64, later: i64, closing: bool)
    ensures
        counter::position_after(position, now, true) == i64::MAX,
        counter::stands(i64::MAX, later, closing),
{
}

/// A second poll in the same step finds nothing to do, so a value is shown once and counted once.
proof fn a_poll_repeated_in_one_step_changes_nothing(position: i64, now: i64, after: i64)
    requires after as int == counter::position_after(position, now, false),
    ensures counter::stands(after, now, false),
{
}

/// No poll takes a meter back to an earlier step.
proof fn a_poll_never_goes_back(position: i64, now: i64, closing: bool)
    ensures counter::position_after(position, now, closing) >= position,
{
}

/// A meter that keeps loses no count: the count of the step that ended is shown, or it goes on.
proof fn a_kept_count_is_shown_or_goes_on<T>(position: i64, now: i64, closing: bool, counted: T, empty: T)
    ensures
        shown_after(counter::in_time(position, now, closing), counted, empty) == counted
            || held_after(counter::in_time(position, now, closing), true, counted, empty) == counted,
{
}

/// The archive refuses a counter owner wherever it refuses the head of that owner.
fn a_counter_owner_has_the_head(owner: u32, home: u32, database: u128, own: u128) {
    let counter = archive::counter_owner(owner, home, database, own);
    let head = archive::archive_owner(owner, home);
    assert(counter <==> head && database == own);
}

/// The cut that a refusal names is the same whichever of the two questions was asked.
fn both_refusals_name_one_cut(owner: u32, home: u32, database: u128, own: u128, version: u64)
    requires owner != home,
{
    let counter = archive::counter_owner(owner, home, database, own);
    let head = archive::archive_owner(owner, home);
    assert(!counter && !head);
    assert((if counter { None } else { Some(version) }) == (if head { None } else { Some(version) }));
}

/// The head that leads a merge states the bound of the merge, and a merge with a row without a bound has none.
proof fn only_a_first_head_leads(at: usize)
    ensures
        merge::led_by(Turn::First(at)) == Some(at),
        merge::led_by(Turn::Exact) is None,
        merge::led_by(Turn::Unread(at)) is None,
        merge::led_by(Turn::Done) is None,
{
}

/// A head without a further row and one that is not read yet both state no bound.
proof fn only_a_bounded_head_states_a_bound<B>(bound: B)
    ensures
        merge::stated(Some(Head::Bounded(bound))) == Some(bound),
        merge::stated(Some(Head::<B>::Unread)) is None,
        merge::stated(Some(Head::<B>::Spent)) is None,
{
}

/// Of two bounds at one key, one covers the other, so the order of a merge leaves no two bounds without an order.
proof fn one_of_two_bounds_covers_the_other(descending: bool, left: Option<u128>, right: Option<u128>)
    ensures covers(descending, left, right) || covers(descending, right, left),
{
}

/// Once no entry has to go, the sum with the new entry is exact and within the budget, and its removal gives the old one back.
proof fn a_cache_with_room_counts_exactly(used: usize, weight: usize, capacity: usize)
    requires !(used + lru::charge(weight) > capacity),
    ensures
        used + lru::charge(weight) <= usize::MAX,
        lru::charge(weight) <= (used + lru::charge(weight)) as usize,
        ((used + lru::charge(weight)) as usize - lru::charge(weight)) as usize == used,
{
}

/// No entry is free, so a cache holds no more entries than its capacity.
proof fn every_entry_takes_room(weight: usize)
    ensures lru::charge(weight) >= 1, lru::charge(lru::charge(weight)) == lru::charge(weight),
{
}

/// The ordered index supplies each retained key's zero-based rank.
fn the_next_age_stands_above_every_retained_age(last: u128, retained: u128, rank: usize, live: usize)
    requires retained <= last, rank < live,
{
    let compact = lru::compact_to(last, live);
    if let Some(base) = compact {
        let packed = lru::next_age(rank as u128);
        let issued = lru::next_age(base);
        assert(packed == rank + 1 && packed <= base && base < issued);
        assert(issued == live + 1);
    } else {
        let issued = lru::next_age(last);
        assert(issued > retained);
    }
}

fn compaction_preserves_the_order_of_every_pair(older: usize, younger: usize)
    requires older < younger,
{
    let earlier = lru::next_age(older as u128);
    let later = lru::next_age(younger as u128);
    assert(earlier > 0 && earlier < later);
}

/// An eviction releases a stored charge, so a retry strictly reduces usage and cannot become too heavy.
fn each_eviction_moves_towards_admission(used: usize, requested: usize, capacity: usize, removed: usize)
    requires 0 < removed <= used,
{
    let before = lru::insertion(used, requested, capacity);
    if let lru::Insertion::EvictOldest = before {
        let left = lru::used_without(used, removed);
        assert(left < used && left + removed == used);
        let retry = lru::insertion(left, requested, capacity);
        assert(!(retry is TooHeavy));
        assert((retry is Store) <==> used + lru::charge(requested) <= capacity + removed);
        assert(left == 0 ==> retry is Store);
    }
}

/// At the end of eviction, inserting the admitted charge and removing it gives the original usage.
fn insertion_and_removal_balance(used: usize, requested: usize, capacity: usize) {
    let action = lru::insertion(used, requested, capacity);
    let admission = lru::admitted(requested, capacity);
    if let Some(weight) = admission {
        assert(weight >= 1);
        let crowded = lru::is_crowded(used, weight, capacity);
        assert(crowded <==> used + lru::charge(requested) > capacity);
        assert(crowded <==> action is EvictOldest);
        if !crowded {
            let total = lru::used_with(used, weight);
            assert(total <= capacity && total == used + lru::charge(requested));
            assert(action is Store);
            if let lru::Insertion::Store { charged, total: stored } = action {
                assert(charged == weight && stored == total);
            }
            let remaining = lru::used_without(total, weight);
            assert(remaining == used);
        }
    } else {
        assert(lru::charge(requested) > capacity);
        assert(action is TooHeavy);
    }
}

}
