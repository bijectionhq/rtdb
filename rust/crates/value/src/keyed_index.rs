//! Indexes beside a map: what a caller asks them is right only while they say the same as the map.
//!
//! [`renote`] keeps a calendar of keys by time and a set of marked keys in step with what each entry says of itself.
//! [`list_under`] and [`relist`] keep the lists of keys by group. Each changes the notes of one key and leaves those of every other
//! one. So an erase that finds rows by such a list misses none, and a counter that is owed is found when it is due.
//!
//! [`least_times`] names each row of a write once, so what stood before is asked of every one of them.
//!
//! The Verus area `keyed_index` proves the calendar and lists over [`crate::keyed`].
//! For the least times it uses the standard map view and the order of row ids directly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::keyed::{Contained, Shown, only, owned};
use crate::{id::Iid, keyed::{Grouped, Members, Rows, map_probe, map_replace}};
use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

/// What an entry says of itself: the time under which the calendar has it, and whether it is marked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Noted<A> {
    pub at: Option<A>,
    pub marked: bool,
}

#[cfg(verus_keep_ghost)]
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
#[cfg_attr(verus_keep_ghost, verus_spec(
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
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires no_empty_list::<G, T, S, M>(*old(map)),
    ensures
        no_empty_list::<G, T, S, M>(*final(map)),
        only(*old(map), *final(map), group, final(map).held(group)),
        (final(map).held(group) is Some) <==>
            (stands || exists|one: T| one != item && #[trigger] listed(*old(map), group, one)),
        forall|other: G| other != group ==> #[trigger] final(map).held(other) == old(map).held(other),
        forall|other: G, one: T| #[trigger] listed(*final(map), other, one)
            == if other == group && one == item { stands } else { listed(*old(map), other, one) },
))]
pub fn list_under<G, T: Copy, S: Grouped<T>, M: Rows<G, S>>(map: &mut M, group: G, item: T, stands: bool) {
    let mut list = match map.take(&group) {
        Some(list) => list,
        None => S::none(),
    };
    if stands { list.enter(item); } else { list.leave(&item); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost held_list = list; }
    if !list.is_none() { map.set(group, list); }
    #[cfg(verus_keep_ghost)]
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
        assert(listed(*map, group, item) == stands);
        if let Some(current) = map.held(group) {
            assert(exists|one: T| current.has(one));
            let one = choose|one: T| current.has(one);
            assert(listed(*map, group, one));
            if one != item { assert(listed(*old(map), group, one)); }
        } else {
            assert forall|one: T| one != item implies !#[trigger] listed(*old(map), group, one) by {
                assert(!listed(*map, group, one));
            }
        }
    }
}

/// Lists `item` under each of `groups` where `stands` says so, and no longer under the others of them.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(model): Ghost<GroupModel<G>>
    requires
        no_empty_list::<G, T, S, M>(*old(map)),
        forall|group: &G| #[trigger] stands.requires((group,)),
        forall|group: &G, out: bool| #[trigger] stands.ensures((group,), out) ==> out == model(*group),
    ensures
        no_empty_list::<G, T, S, M>(*final(map)),
        forall|group: G| !groups@.contains(group) ==> #[trigger] final(map).held(group) == old(map).held(group),
        forall|group: G, one: T| #[trigger] listed(*final(map), group, one)
            == if groups@.contains(group) && one == item { model(group) } else { listed(*old(map), group, one) },
))]
pub fn relist<G, T: Copy, S: Grouped<T>, M: Rows<G, S>, Stands: Fn(&G) -> bool>(map: &mut M, item: T, groups: Vec<G>, stands: Stands) {
    let mut left = groups;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut done: Set<G> = Set::empty(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            no_empty_list::<G, T, S, M>(*map),
            forall|group: &G| #[trigger] stands.requires((group,)),
            forall|group: &G, out: bool| #[trigger] stands.ensures((group,), out) ==> out == model(*group),
            forall|group: G| #[trigger] groups@.contains(group) <==> done.contains(group) || left@.contains(group),
            forall|group: G| !done.contains(group) ==> #[trigger] map.held(group) == old(map).held(group),
            forall|group: G, one: T| #[trigger] listed(*map, group, one)
                == if done.contains(group) && one == item { model(group) } else { listed(*old(map), group, one) },
        ensures left@.len() == 0,
        decreases left@.len(),
    ))]
    while left.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = left@; }
        let Some(group) = left.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = group; }
        let now = stands(&group);
        list_under(map, group, item, now);
        #[cfg(verus_keep_ghost)]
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

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {
        lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
    };

    /// `key` is asked for from a time at or below both `at` and `now`.
    pub open spec fn asked_by(asked: Map<Iid, i64>, key: Iid, at: i64, now: i64) -> bool {
        asked.contains_key(key) && asked[key] <= at && asked[key] <= now
    }

    /// The history read of this row includes the instant `through`.
    pub open spec fn requested(asked: Map<Iid, i64>, key: Iid, through: i64) -> bool {
        asked.contains_key(key) && asked[key] <= through
    }

    /// The write touches this row and either an event or the commit reaches the cutoff.
    pub open spec fn reaches(rows: Seq<(Iid, i64)>, key: Iid, through: i64, now: i64) -> bool {
        exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == key && (rows[i].1 <= through || now <= through)
    }

    /// The start comes from a write of this row or the commit itself, and the row was written.
    pub open spec fn supplied(rows: Seq<(Iid, i64)>, key: Iid, from: i64, now: i64) -> bool {
        exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]).0 == key && (from == now || from == rows[i].1)
    }
}

/// Asks for each key that `rows` name, once, from the least of its times on, and from `now` on at the latest. No other key is
/// asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        btree_map_inv(final(asked)),
        forall|key: Iid, through: i64| #[trigger] requested(final(asked)@, key, through) <==> reaches(rows@, key, through, now),
        forall|i: int| 0 <= i < rows@.len() ==> asked_by(final(asked)@, (#[trigger] rows@[i]).0, rows@[i].1, now),
        forall|key: Iid| #[trigger] final(asked)@.contains_key(key) ==> supplied(rows@, key, final(asked)@[key], now),
))]
pub fn least_times(asked: &mut BTreeMap<Iid, i64>, rows: &[(Iid, i64)], now: i64) {
    #[cfg(verus_keep_ghost)]
    proof! { crate::iid_order::iids_are_ordered(); }
    let mut starts = BTreeMap::<Iid, i64>::new();
    let mut at = 0_usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<Iid>(), obeys_cmp_concrete_eq::<Iid>(), btree_map_inv(&starts),
            at <= rows@.len(),
            forall|i: int| 0 <= i < at ==> asked_by(starts@, (#[trigger] rows@[i]).0, rows@[i].1, now),
            forall|key: Iid| #[trigger] starts@.contains_key(key) ==>
                starts@[key] <= now && supplied(rows@.take(at as int), key, starts@[key], now),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (key, time) = rows[at];
        #[cfg(verus_keep_ghost)]
        proof! {
            let prefix = rows@.take(at as int);
            let next = rows@.take(at as int + 1);
            assert(next[at as int] == (key, time));
            assert(supplied(next, key, time, now));
            assert(supplied(next, key, now, now));
            assert forall|other: Iid| #[trigger] starts@.contains_key(other)
                implies supplied(next, other, starts@[other], now) by {
                assert(supplied(prefix, other, starts@[other], now));
                let i = choose|i: int| 0 <= i < prefix.len() && (#[trigger] prefix[i]).0 == other
                    && (starts@[other] == now || starts@[other] == prefix[i].1);
                assert(next[i] == prefix[i]);
            }
        }
        let found = map_probe(&starts, &key);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost previous = owned(found); }
        let from = match found {
            Some(from) => *from,
            None => now,
        };
        let _replaced = map_replace(&mut starts, key, if time < from { time } else { from });
        #[cfg(verus_keep_ghost)]
        proof! { assert(_replaced == previous); }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rows@.take(at as int) =~= rows@);
        assert forall|key: Iid, through: i64| #[trigger] requested(starts@, key, through) <==> reaches(rows@, key, through, now) by {
            if requested(starts@, key, through) {
                assert(supplied(rows@, key, starts@[key], now));
                let i = choose|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).0 == key
                    && (starts@[key] == now || starts@[key] == rows@[i].1);
                assert(rows@[i].1 <= through || now <= through);
            }
            if reaches(rows@, key, through, now) {
                let i = choose|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).0 == key
                    && (rows@[i].1 <= through || now <= through);
                assert(asked_by(starts@, key, rows@[i].1, now));
            }
        }
    }
    *asked = starts;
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
        let (one, two, three) = (Iid([1; 16]), Iid([2; 16]), Iid([3; 16]));
        let mut asked = BTreeMap::new();
        least_times(&mut asked, &[(two, 30), (one, 70), (two, 20), (two, 60), (three, i64::MIN)], 50);
        assert_eq!(asked, BTreeMap::from([(one, 50), (two, 20), (three, i64::MIN)]));
        let expected = asked.clone();
        asked.insert(Iid([4; 16]), i64::MIN);
        least_times(&mut asked, &[(three, i64::MIN), (two, 60), (two, 20), (one, 70), (two, 30), (two, 20)], 50);
        assert_eq!(asked, expected);
        least_times(&mut asked, &[], 50);
        assert!(asked.is_empty());
    }

    #[test]
    fn history_reaches_the_cutoff_exactly_when_an_event_or_the_commit_does() {
        let (one, two, absent) = (Iid([1; 16]), Iid([2; 16]), Iid([3; 16]));
        let rows = [(one, 5), (one, -3), (two, i64::MAX), (one, -3)];
        let mut asked = BTreeMap::from([(absent, i64::MIN)]);
        for now in [i64::MIN, -3, 0, i64::MAX] {
            least_times(&mut asked, &rows, now);
            for key in [one, two, absent] {
                for through in [i64::MIN, -4, -3, -1, 0, 5, i64::MAX] {
                    let needed = rows.iter().any(|&(row, time)| row == key && (time <= through || now <= through));
                    assert_eq!(asked.get(&key).is_some_and(|&from| from <= through), needed);
                }
            }
        }
    }

    #[test]
    fn a_group_lists_what_stands_and_goes_with_its_last_item() {
        let mut map = imbl::OrdMap::<u8, imbl::OrdSet<String>>::new();
        let (one, other) = (String::from("one"), String::from("other"));
        relist(&mut map, &one, vec![1, 2, 2], |_| true);
        list_under(&mut map, 2, &other, true);
        let before = map.clone();
        relist(&mut map, &one, vec![2, 3, 2], |_| false);
        assert_eq!(map.get(&1), before.get(&1));
        assert!(before.get(&2).unwrap().contains(&one));
        assert_eq!(map, [(1, [one.clone()].into_iter().collect()), (2, [other.clone()].into_iter().collect())].into_iter().collect());
        relist(&mut map, &one, vec![1, 1], |_| false);
        assert!(!map.contains_key(&1));
        list_under(&mut map, 2, &other, false);
        assert!(map.is_empty());
        let empty = map.clone();
        list_under(&mut map, 2, &other, false);
        list_under(&mut map, 2, &one, true);
        list_under(&mut map, 2, &one, true);
        list_under(&mut map, 2, &other, false);
        assert_eq!(map.len(), 1);
        assert_eq!(map.get(&2).unwrap().len(), 1);
        assert!(map.get(&2).unwrap().contains(&one));
        assert!(empty.is_empty());
        assert_eq!(before.get(&2).unwrap().len(), 2);
        assert!(before.get(&2).unwrap().contains(&other));

        let mut pairs = BTreeSet::from([(2_u8, one.clone())]);
        for (group, item, stands) in [
            (1, &one, true), (2, &other, true), (2, &one, false), (1, &one, false),
            (3, &one, false), (2, &other, false), (1, &other, true), (2, &one, true),
        ] {
            list_under(&mut map, group, item, stands);
            let pair = (group, item.clone());
            if stands { pairs.insert(pair); } else { pairs.remove(&pair); }
            assert!(map.iter().all(|(_, members)| !members.is_empty()));
            let actual: BTreeSet<_> = map.iter().flat_map(|(&g, members)| {
                members.iter().map(move |member| (g, member.clone()))
            }).collect();
            assert_eq!(actual, pairs);
        }
    }
}
