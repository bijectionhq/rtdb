//! Indexes beside a map: what a caller asks them is right only while they say the same as the map.
//!
//! [`renote`] keeps a calendar of keys by time and a set of marked keys in step with what each entry says of itself.
//! [`list_under`] and [`relist`] keep the lists of keys by group. Each changes the notes of one key and leaves those of every other
//! one. So an erase that finds rows by such a list misses none, and a counter that is owed is found when it is due.
//!
//! [`least_times`] names each row of a write once, so what stood before is asked of every one of them.
//!
//! The Verus area `keyed_index` proves them over [`crate::keyed`].

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::keyed::{Contained, Shown};
use crate::keyed::{Grouped, Members, Rows, Tables};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// What an entry says of itself: the time under which the calendar has it, and whether it is marked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Noted<A> {
    pub at: Option<A>,
    pub marked: bool,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub type GroupModel<G> = spec_fn(G) -> bool;

    /// The calendar and the marks say of `key` what `noted` says, and nothing else.
    pub open spec fn notes<A, K, Times: Contained<(A, K)>, Marks: Contained<K>>(times: Times, marks: Marks, key: K, noted: Noted<A>) -> bool {
        &&& forall|at: A| #[trigger] times.has((at, key)) <==> noted.at == Some(at)
        &&& marks.has(key) <==> noted.marked
    }

    /// `after` says of every key but `key` what `before` says.
    pub open spec fn others_stay<A, K, Times: Contained<(A, K)>, Marks: Contained<K>>(
        before: (Times, Marks), after: (Times, Marks), key: K,
    ) -> bool {
        &&& forall|at: A, other: K| other != key ==> #[trigger] after.0.has((at, other)) == before.0.has((at, other))
        &&& forall|other: K| other != key ==> #[trigger] after.1.has(other) == before.1.has(other)
    }

    /// `item` is listed under `group`.
    pub open spec fn listed<G, T, S: Contained<T>, M: Shown<G, S>>(map: M, group: G, item: T) -> bool {
        map.held(group) matches Some(list) && list.has(item)
    }

    /// No group stays with an empty list.
    pub open spec fn no_empty_list<G, T, S: Contained<T>, M: Shown<G, S>>(map: M) -> bool {
        forall|group: G| (#[trigger] map.held(group)) matches Some(list) ==> exists|item: T| list.has(item)
    }
}

/// Takes the notes of `key` from what its entry `was` to what it is `now`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires notes(*old(times), *old(marks), key, was),
    ensures
        notes(*final(times), *final(marks), key, now),
        others_stay((*old(times), *old(marks)), (*final(times), *final(marks)), key),
))]
pub fn renote<A: Copy, K: Copy, Times: Members<(A, K)>, Marks: Members<K>>(
    times: &mut Times, marks: &mut Marks, key: K, was: Noted<A>, now: Noted<A>,
) {
    if let Some(at) = was.at { times.leave(&(at, key)); }
    if let Some(at) = now.at { times.enter((at, key)); }
    if now.marked { marks.enter(key); } else { marks.leave(&key); }
}

/// Lists `item` under `group`, or no longer. A group goes with its last item.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires no_empty_list::<G, T, S, M>(*old(map)),
    ensures
        no_empty_list::<G, T, S, M>(*final(map)),
        forall|other: G, one: T| #[trigger] listed(*final(map), other, one)
            == if other == group && one == item { stands } else { listed(*old(map), other, one) },
))]
pub fn list_under<G, T: Copy, S: Grouped<T>, M: Rows<G, S>>(map: &mut M, group: G, item: T, stands: bool) {
    let mut list = match map.take(&group) {
        Some(list) => list,
        None => S::none(),
    };
    if stands { list.enter(item); } else { list.leave(&item); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost held_list = list; }
    if !list.is_none() { map.set(group, list); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|other: G| (#[trigger] map.held(other)) is Some implies exists|one: T| map.held(other)->Some_0.has(one) by {
            if other == group {
                assert(map.held(other)->Some_0 == held_list);
            } else {
                assert(old(map).held(other) == map.held(other));
            }
        }
        assert forall|other: G, one: T| #[trigger] listed(*map, other, one)
            == (if other == group && one == item { stands } else { listed(*old(map), other, one) }) by {
            if other == group { assert(held_list.has(one) == (if one == item { stands } else { listed(*old(map), other, one) })); }
        }
    }
}

/// Lists `item` under each of `groups` where `stands` says so, and no longer under the others of them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    with Ghost(model): Ghost<GroupModel<G>>
    requires
        no_empty_list::<G, T, S, M>(*old(map)),
        forall|group: &G| #[trigger] stands.requires((group,)),
        forall|group: &G, out: bool| #[trigger] stands.ensures((group,), out) ==> out == model(*group),
    ensures
        no_empty_list::<G, T, S, M>(*final(map)),
        forall|group: G, one: T| #[trigger] listed(*final(map), group, one)
            == if groups@.contains(group) && one == item { model(group) } else { listed(*old(map), group, one) },
))]
pub fn relist<G, T: Copy, S: Grouped<T>, M: Rows<G, S>, Stands: Fn(&G) -> bool>(map: &mut M, item: T, groups: Vec<G>, stands: Stands) {
    let mut left = groups;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost mut done: Set<G> = Set::empty(); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            no_empty_list::<G, T, S, M>(*map),
            forall|group: &G| #[trigger] stands.requires((group,)),
            forall|group: &G, out: bool| #[trigger] stands.ensures((group,), out) ==> out == model(*group),
            forall|group: G| #[trigger] groups@.contains(group) <==> done.contains(group) || left@.contains(group),
            forall|group: G, one: T| #[trigger] listed(*map, group, one)
                == if done.contains(group) && one == item { model(group) } else { listed(*old(map), group, one) },
        ensures left@.len() == 0,
        decreases left@.len(),
    ))]
    while left.len() > 0 {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = left@; }
        let Some(group) = left.pop() else { break };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost named = group; }
        let now = stands(&group);
        list_under(map, group, item, now);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|other: G| before.contains(other) <==> left@.contains(other) || other == named by {
                if before.contains(other) {
                    let i = choose|i: int| 0 <= i < before.len() && before[i] == other;
                    if i < left@.len() { assert(left@[i] == other); }
                }
                if left@.contains(other) {
                    let i = choose|i: int| 0 <= i < left@.len() && left@[i] == other;
                    assert(before[i] == other);
                }
                assert(before[left@.len() as int] == named);
            }
            done = done.insert(named);
        }
    }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// `key` is asked for from a time at or below both `at` and `now`.
    pub open spec fn asked_by<K, M: Shown<K, i64>>(asked: M, key: K, at: i64, now: i64) -> bool {
        asked.held(key) matches Some(from) && from <= at && from <= now
    }

    /// `rows` name `key`.
    pub open spec fn names<K>(rows: Seq<(K, i64)>, key: K) -> bool {
        exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == key
    }
}

/// Asks for each key that `rows` name, once, from the least of its times on, and from `now` on at the latest. No other key is
/// asked for.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires forall|key: K| (#[trigger] old(asked).held(key)) is None,
    ensures
        forall|i: int| 0 <= i < rows@.len() ==> asked_by(*final(asked), (#[trigger] rows@[i]).0, rows@[i].1, now),
        forall|key: K| (#[trigger] final(asked).held(key)) is Some ==> names(rows@, key),
))]
pub fn least_times<K: Copy, M: Tables<K, i64>>(asked: &mut M, rows: &[(K, i64)], now: i64) {
    let mut at = 0_usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= rows@.len(),
            forall|i: int| 0 <= i < at ==> asked_by(*asked, (#[trigger] rows@[i]).0, rows@[i].1, now),
            forall|key: K| (#[trigger] asked.held(key)) matches Some(from) ==> from <= now && names(rows@, key),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (key, time) = rows[at];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(rows@[at as int].0 == key); }
        let from = match asked.get(&key) {
            Some(from) => *from,
            None => now,
        };
        asked.set(key, if time < from { time } else { from });
        at += 1;
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use super::*;

    #[test]
    fn the_calendar_and_the_marks_follow_the_entries() {
        let mut entries = BTreeMap::<String, Noted<i64>>::new();
        let (mut times, mut marks) = (BTreeSet::<(i64, String)>::new(), BTreeSet::<String>::new());
        let none = Noted { at: None, marked: false };
        for step in 0..60_i64 {
            let key = format!("k{}", step % 7);
            let now = Noted { at: (step % 4 != 0).then_some(step % 5), marked: step % 3 == 0 };
            renote(&mut times, &mut marks, &key, entries.get(&key).copied().unwrap_or(none), now);
            entries.insert(key, now);
            assert_eq!(times, entries.iter().filter_map(|(key, noted)| Some((noted.at?, key.clone()))).collect());
            assert_eq!(marks, entries.iter().filter(|(_, noted)| noted.marked).map(|(key, _)| key.clone()).collect());
        }
    }

    #[test]
    fn each_key_is_asked_for_from_its_least_time_on() {
        let mut asked = BTreeMap::<u8, i64>::new();
        least_times(&mut asked, &[(2_u8, 30), (1, 70), (2, 20), (2, 60)], 50);
        assert_eq!(asked, BTreeMap::from([(1, 50), (2, 20)]));
    }

    #[test]
    fn a_group_lists_what_stands_and_goes_with_its_last_item() {
        let mut map = imbl::OrdMap::<u8, imbl::OrdSet<String>>::new();
        let (one, other) = (String::from("one"), String::from("other"));
        relist(&mut map, &one, vec![1, 2, 2], |_| true);
        list_under(&mut map, 2, &other, true);
        relist(&mut map, &one, vec![2, 3], |_| false);
        assert_eq!(map, [(1, [one.clone()].into_iter().collect()), (2, [other.clone()].into_iter().collect())].into_iter().collect());
        list_under(&mut map, 1, &one, false);
        assert!(!map.contains_key(&1));
    }
}
