//! `TrieKey::may_hold_at` over the date a file's key spells.

use crate::{dated_file::{date_end, last_end, may_hold}, probe_step::{MarkStep, all_marked, checks}};
use vstd::prelude::*;

verus! {

/// A version valid until `valid_to` and superseded at `closed` is current at the valid and the system time.
pub open spec fn within(valid: i64, system: i64, valid_to: i64, closed: i64) -> bool {
    valid < valid_to && system < closed
}

/// DATED-FILE-1: a file that `may_hold_at` leaves unread holds no version current at a valid and a system time both at or
/// after the floor, when its date passes the last coordinate of each of its versions.
fn a_skipped_file_answers_nothing(days: Option<i64>, floor: i64) -> (reads: bool)
    ensures
        !reads ==> days is Some && forall|valid_to: i64, closed: i64, valid: i64, system: i64|
            last_end(valid_to, closed) <= days->0 * 86_400_000_000 && floor <= valid && floor <= system
                ==> !(#[trigger] within(valid, system, valid_to, closed)),
{
    may_hold(date_end(days), floor)
}

/// UNIT-FILTER-1: a filter finds a value that was added to it, whatever was in it before and whatever is added later.
fn an_added_value_is_found<F: Fn(u32) -> bool, const K: usize>(
    added: &[u32; K], later: &[u32; K], is_marked: F, holds: Ghost<spec_fn(u32) -> bool>,
) -> (found: bool)
    requires
        checks(is_marked, holds@),
        forall|p: u32| (exists|i: int| 0 <= i < K && added@[i] == p) ==> #[trigger] holds@(p),
        forall|p: u32| (exists|i: int| 0 <= i < K && later@[i] == p) ==> #[trigger] holds@(p),
    ensures found,
{
    let mut seen: Ghost<Set<u32>> = Ghost(Set::empty());
    let mut first = MarkStep::<K>::new();
    loop
        invariant
            first.done() <= K,
            forall|j: int| 0 <= j < first.done() ==> seen@.contains(#[trigger] added@[j]),
        ensures
            forall|j: int| 0 <= j < K ==> seen@.contains(#[trigger] added@[j]),
        decreases K - first.done(),
    {
        let Some(place) = first.next_place(added) else { break };
        proof { seen@ = seen@.insert(place); }
    }
    let mut second = MarkStep::<K>::new();
    loop
        invariant
            second.done() <= K,
            forall|j: int| 0 <= j < K ==> seen@.contains(#[trigger] added@[j]),
            forall|j: int| 0 <= j < second.done() ==> seen@.contains(#[trigger] later@[j]),
        ensures
            forall|j: int| 0 <= j < K ==> seen@.contains(#[trigger] added@[j]),
        decreases K - second.done(),
    {
        let Some(place) = second.next_place(later) else { break };
        proof { seen@ = seen@.insert(place); }
    }
    proof {
        assert forall|i: int| 0 <= i < K implies holds@(#[trigger] added@[i]) by {
            assert(seen@.contains(added@[i]));
        }
    }
    all_marked(is_marked, added)
}

}
