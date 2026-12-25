//! Which pools are scanned for stopped fork attaches, and which wait for the next review.
//!
//! A review starts a scan of every present pool that has none running, from where its last scan stood. So a slow pool
//! delays no other, and no pool is scanned twice at a time: two scans at once would each hold half of what "found twice in
//! a row" is judged by. A pool that is absent at a review is forgotten, unless its scan still runs.
//!
//! `verification/verus/attach_turns` proves the step, and `verification/tla/AttachTurns` checks that every resident pool
//! keeps being scanned, over the transitions that this file is run for.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};

use rtdb_effects::actor::contract::ActorCore;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_effects::actor::contract::Law;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::obeys_eq_spec_properties,
    multiset::Multiset,
    prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec}},
};

/// The pools between scans, with where each scan stands, and the pools that are being scanned.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
pub(super) struct AttachTurns<K, S> {
    idle: BTreeMap<K, S>,
    busy: BTreeSet<K>,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
pub(super) enum PoolNews<K, S> {
    /// It is time to scan, and these pools are present.
    Review(Vec<K>),
    /// The scan of `pool` ended, and the next one goes on from `scan`.
    Scanned { pool: K, scan: S },
}

/// Scan `pool` once, from where `scan` stands.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub(super) struct StartScan<K, S> {
    pub(super) pool: K,
    pub(super) scan: S,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// Two pool names compare equal under the key order.
    pub(super) open spec fn same<K: Ord>(a: K, b: K) -> bool { a.cmp_spec(&b) is Equal }

    proof fn same_refl<K: Ord>(a: K)
        requires obeys_cmp::<K>(),
        ensures same(a, a),
    {
        reveal(obeys_cmp_ord);
        reveal(obeys_cmp_partial_ord);
        reveal(obeys_eq_spec_properties);
        reveal(obeys_partial_cmp_spec_properties);
        assert(a.partial_cmp_spec(&a) == Some(a.cmp_spec(&a)));
    }

    proof fn same_sym<K: Ord>(a: K, b: K)
        requires obeys_cmp::<K>(), same(a, b),
        ensures same(b, a),
    {
        reveal(obeys_cmp_ord);
        reveal(obeys_cmp_partial_ord);
        reveal(obeys_eq_spec_properties);
        reveal(obeys_partial_cmp_spec_properties);
        assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
        assert(b.partial_cmp_spec(&a) == Some(b.cmp_spec(&a)));
    }

    proof fn same_trans<K: Ord>(a: K, b: K, c: K)
        requires obeys_cmp::<K>(), same(a, b), same(b, c),
        ensures same(a, c),
    {
        reveal(obeys_cmp_ord);
        reveal(obeys_cmp_partial_ord);
        reveal(obeys_eq_spec_properties);
        reveal(obeys_partial_cmp_spec_properties);
        assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
        assert(b.partial_cmp_spec(&c) == Some(b.cmp_spec(&c)));
        assert(a.partial_cmp_spec(&c) == Some(a.cmp_spec(&c)));
    }

    /// The premise about the type of a pool's name: its order is lawful, and a clone compares equal to what it was cloned
    /// from.
    pub(super) open spec fn named<K: Ord + Clone>() -> bool {
        &&& obeys_cmp::<K>()
        &&& forall|a: K, b: K| #[trigger] cloned(a, b) ==> same(a, b)
    }

    broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;

    pub(super) open spec fn has_set<K: Ord>(set: Set<K>, k: K) -> bool {
        exists|key: K| #[trigger] set.contains(key) && same(k, key)
    }

    pub(super) open spec fn has_map<K: Ord, S>(map: Map<K, S>, k: K) -> bool {
        exists|key: K| #[trigger] map.contains_key(key) && same(k, key)
    }

    pub(super) open spec fn map_at<K: Ord, S>(map: Map<K, S>, k: K) -> S {
        map[choose|key: K| #[trigger] map.contains_key(key) && same(k, key)]
    }

    pub(super) open spec fn in_seq<K: Ord>(seq: Seq<K>, k: K) -> bool {
        exists|i: int| 0 <= i < seq.len() && same(k, #[trigger] seq[i])
    }

    proof fn one_map_place<K: Ord, S>(map: BTreeMap<K, S>, key: K, held: K)
        requires obeys_cmp::<K>(), btree_map_inv(&map), map@.contains_key(held), same(key, held),
        ensures forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) ==> other == held,
    {
        same_sym(key, held);
        assert forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) implies other == held by {
            same_trans(held, key, other);
        }
    }

    proof fn one_set_place<K: Ord>(set: BTreeSet<K>, key: K, held: K)
        requires obeys_cmp::<K>(), btree_set_inv(&set), set@.contains(held), same(key, held),
        ensures forall|other: K| #[trigger] set@.contains(other) && same(key, other) ==> other == held,
    {
        same_sym(key, held);
        assert forall|other: K| #[trigger] set@.contains(other) && same(key, other) implies other == held by {
            same_trans(held, key, other);
        }
    }

    pub(super) closed spec fn ordered<K: Ord + Clone, S>(idle: &BTreeMap<K, S>, busy: &BTreeSet<K>) -> bool {
        named::<K>() && btree_map_inv(idle) && btree_set_inv(busy)
    }

    /// What `started` is, once the pools `seen` were taken up: one scan for each of them that was not busy, from where the
    /// last one stood.
    pub(super) open spec fn starts<K: Ord, S>(
        started: Seq<StartScan<K, S>>, seen: spec_fn(K) -> bool, busy: Set<K>, idle: Map<K, S>,
    ) -> bool {
        &&& forall|i: int, j: int| 0 <= i < j < started.len()
            ==> !same((#[trigger] started[i]).pool, (#[trigger] started[j]).pool)
        &&& forall|i: int| 0 <= i < started.len() ==> {
            &&& seen((#[trigger] started[i]).pool)
            &&& !has_set(busy, started[i].pool)
            &&& has_map(idle, started[i].pool) ==> started[i].scan == map_at(idle, started[i].pool)
        }
        &&& forall|k: K| #[trigger] seen(k) && !has_set(busy, k)
            ==> exists|i: int| 0 <= i < started.len() && same((#[trigger] started[i]).pool, k)
    }

    /// The running scans of a review are those from before and the started ones.
    proof fn counts<K: Ord, S>(running: Multiset<StartScan<K, S>>, started: Seq<StartScan<K, S>>, seen: spec_fn(K) -> bool, busy: Set<K>, idle: Map<K, S>)
        requires obeys_cmp::<K>(), starts(started, seen, busy, idle),
        ensures
            forall|e: StartScan<K, S>| #[trigger] running.add(started.to_multiset()).count(e)
                == running.count(e) + if started.contains(e) { 1nat } else { 0nat },
    {
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        assert(started.no_duplicates()) by {
            assert forall|i: int, j: int| 0 <= i < j < started.len() implies started[i] != started[j] by {
                if started[i] == started[j] { same_refl(started[i].pool); }
            }
        }
        started.lemma_multiset_has_no_duplicates();
        assert forall|e: StartScan<K, S>| #[trigger] running.add(started.to_multiset()).count(e)
            == running.count(e) + if started.contains(e) { 1nat } else { 0nat } by {
            assert(started.contains(e) <==> started.to_multiset().count(e) > 0);
            if started.contains(e) { assert(started.to_multiset().contains(e)); }
        }
    }

    impl<K: Ord + Clone, S: Default> Law<PoolNews<K, S>, StartScan<K, S>> for AttachTurns<K, S> {
        /// The busy pools are exactly the pools with a running scan, and each has one.
        closed spec fn holds(&self, running: Multiset<StartScan<K, S>>) -> bool {
            &&& named::<K>()
            &&& btree_map_inv(&self.idle)
            &&& btree_set_inv(&self.busy)
            &&& forall|k: K| #[trigger] has_map(self.idle@, k) ==> !has_set(self.busy@, k)
            &&& forall|e: StartScan<K, S>| #[trigger] running.count(e) > 0 ==> running.count(e) == 1 && has_set(self.busy@, e.pool)
            &&& forall|a: StartScan<K, S>, b: StartScan<K, S>|
                #[trigger] running.count(a) > 0 && #[trigger] running.count(b) > 0 && same(a.pool, b.pool) ==> a == b
            &&& forall|k: K| #[trigger] has_set(self.busy@, k)
                ==> exists|e: StartScan<K, S>| #[trigger] running.count(e) > 0 && same(e.pool, k)
        }

        closed spec fn arrives(message: PoolNews<K, S>) -> bool { message is Review }

        closed spec fn answers(effect: StartScan<K, S>, message: PoolNews<K, S>) -> bool {
            message matches PoolNews::Scanned { pool, .. } && same(pool, effect.pool)
        }
    }

    /// What the invariant is for: no pool has two running scans.
    pub(super) proof fn one_scan_each<K: Ord + Clone, S: Default>(turns: &AttachTurns<K, S>, running: Multiset<StartScan<K, S>>)
        requires turns.holds(running),
        ensures
            forall|e: StartScan<K, S>| #[trigger] running.count(e) <= 1,
            forall|a: StartScan<K, S>, b: StartScan<K, S>|
                #[trigger] running.count(a) > 0 && #[trigger] running.count(b) > 0 && a.pool == b.pool ==> a == b,
    {
        assert forall|a: StartScan<K, S>, b: StartScan<K, S>|
            #[trigger] running.count(a) > 0 && #[trigger] running.count(b) > 0 && a.pool == b.pool implies a == b by {
            same_refl(a.pool);
        }
    }

    #[verifier::spinoff_prover]
    proof fn reviewed_unique<K: Ord + Clone, S: Default>(
        before: AttachTurns<K, S>, running: Multiset<StartScan<K, S>>, present: Seq<K>, started: Seq<StartScan<K, S>>,
        live: Multiset<StartScan<K, S>>, a: StartScan<K, S>, b: StartScan<K, S>,
    )
        requires
            obeys_cmp::<K>(),
            forall|e: StartScan<K, S>| #[trigger] running.count(e) > 0 ==> has_set(before.busy@, e.pool),
            forall|x: StartScan<K, S>, y: StartScan<K, S>|
                #[trigger] running.count(x) > 0 && #[trigger] running.count(y) > 0 && same(x.pool, y.pool) ==> x == y,
            forall|e: StartScan<K, S>| #[trigger] live.count(e) == running.count(e) + if started.contains(e) { 1nat } else { 0nat },
            forall|i: int, j: int| 0 <= i < j < started.len()
                ==> !same((#[trigger] started[i]).pool, (#[trigger] started[j]).pool),
            forall|i: int| 0 <= i < started.len() ==> !has_set(before.busy@, (#[trigger] started[i]).pool),
            live.count(a) > 0, live.count(b) > 0, same(a.pool, b.pool),
        ensures a == b,
    {
        hide(same);
        if started.contains(a) {
            let i = choose|i: int| 0 <= i < started.len() && started[i] == a;
            assert(!has_set(before.busy@, started[i].pool));
            if running.count(b) > 0 {
                assert(has_set(before.busy@, b.pool));
                let key = choose|key: K| #[trigger] before.busy@.contains(key) && same(b.pool, key);
                same_trans(started[i].pool, b.pool, key);
                assert(has_set(before.busy@, started[i].pool));
            }
            if started.contains(b) {
                let j = choose|j: int| 0 <= j < started.len() && started[j] == b;
                if i < j { assert(!same(started[i].pool, started[j].pool)); }
                if j < i { same_sym(started[i].pool, started[j].pool); assert(!same(started[j].pool, started[i].pool)); }
            }
        } else if started.contains(b) {
            let j = choose|j: int| 0 <= j < started.len() && started[j] == b;
            assert(!has_set(before.busy@, started[j].pool));
            assert(has_set(before.busy@, a.pool));
            let key = choose|key: K| #[trigger] before.busy@.contains(key) && same(a.pool, key);
            same_sym(a.pool, started[j].pool);
            same_trans(started[j].pool, a.pool, key);
            assert(has_set(before.busy@, started[j].pool));
        }
    }

    #[verifier::spinoff_prover]
    proof fn reviewed<K: Ord + Clone, S: Default>(
        before: AttachTurns<K, S>, running: Multiset<StartScan<K, S>>, present: Seq<K>, after: AttachTurns<K, S>, started: Seq<StartScan<K, S>>,
    )
        requires
            before.holds(running), ordered(&after.idle, &after.busy), after.idle@ == Map::<K, S>::empty(),
            forall|k: K| #[trigger] has_set(after.busy@, k) <==> has_set(before.busy@, k) || in_seq(present, k),
            starts(started, |k: K| in_seq(present, k), before.busy@, before.idle@),
        ensures after.holds(running.add(started.to_multiset())),
    {
        hide(same);
        hide(starts);
        hide(ordered);
        let seen = |k: K| in_seq(present, k);
        counts(running, started, seen, before.busy@, before.idle@);
        let live = running.add(started.to_multiset());
        assert forall|e: StartScan<K, S>| #[trigger] live.count(e) > 0
            implies live.count(e) == 1 && has_set(after.busy@, e.pool) by {
            if started.contains(e) {
                reveal(starts);
                let i = choose|i: int| 0 <= i < started.len() && started[i] == e;
                assert(seen(started[i].pool));
                assert(running.count(e) == 0);
            }
        }
        assert forall|k: K| #[trigger] has_set(after.busy@, k)
            implies exists|e: StartScan<K, S>| #[trigger] live.count(e) > 0 && same(e.pool, k) by {
            if has_set(before.busy@, k) {
                let e = choose|e: StartScan<K, S>| #[trigger] running.count(e) > 0 && same(e.pool, k);
                assert(live.count(e) > 0);
            } else {
                reveal(starts);
                assert(seen(k));
                let i = choose|i: int| 0 <= i < started.len() && same((#[trigger] started[i]).pool, k);
                assert(started.contains(started[i]));
                assert(live.count(started[i]) > 0);
            }
        }
        assert forall|a: StartScan<K, S>, b: StartScan<K, S>|
            #[trigger] live.count(a) > 0 && #[trigger] live.count(b) > 0 && same(a.pool, b.pool) implies a == b by {
            reveal(starts);
            reviewed_unique(before, running, present, started, live, a, b);
        }
        reveal(ordered);
    }

    proof fn scanned<K: Ord + Clone, S: Default>(
        before: AttachTurns<K, S>, running: Multiset<StartScan<K, S>>, done: StartScan<K, S>, after: AttachTurns<K, S>, started: Seq<StartScan<K, S>>,
    )
        requires
            before.holds(running), running.count(done) > 0, started.len() == 0, ordered(&after.idle, &after.busy),
            forall|k: K| #[trigger] has_set(after.busy@, k) <==> has_set(before.busy@, k) && !same(k, done.pool),
            forall|k: K| #[trigger] has_map(after.idle@, k) <==> has_map(before.idle@, k) || same(k, done.pool),
        ensures after.holds(running.remove(done).add(started.to_multiset())),
    {
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        let live = running.remove(done).add(started.to_multiset());
        assert(started =~= Seq::empty());
        assert(live =~= running.remove(done));
        assert forall|k: K| #[trigger] has_set(after.busy@, k)
            implies exists|e: StartScan<K, S>| #[trigger] live.count(e) > 0 && same(e.pool, k) by {
            let e = choose|e: StartScan<K, S>| #[trigger] running.count(e) > 0 && same(e.pool, k);
            if e == done { same_sym(done.pool, k); assert(same(k, done.pool)); }
            assert(live.count(e) > 0);
        }
        assert forall|e: StartScan<K, S>| #[trigger] live.count(e) > 0
            implies live.count(e) == 1 && has_set(after.busy@, e.pool) by {
            assert(running.count(e) > 0);
            if same(e.pool, done.pool) { assert(e == done); }
        }
        assert forall|a: StartScan<K, S>, b: StartScan<K, S>|
            #[trigger] live.count(a) > 0 && #[trigger] live.count(b) > 0 && same(a.pool, b.pool) implies a == b by {
            assert(running.count(a) > 0 && running.count(b) > 0);
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<K: Ord + Clone, S: Default> AttachTurns<K, S> {
    /// No pool is known yet.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures named::<K>() ==> out.holds(Multiset::empty())))]
    pub(super) fn new() -> Self {
        Self { idle: BTreeMap::new(), busy: BTreeSet::new() }
    }

    /// Every present pool is busy afterwards, and the scans that start are those of the present pools that were not. Each
    /// goes on from where the last one of its pool stood.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            ordered(&self.idle, &self.busy) ==> {
                &&& ordered(&out.0.idle, &out.0.busy)
                &&& out.0.idle@ == Map::<K, S>::empty()
                &&& forall|k: K| #[trigger] has_set(out.0.busy@, k) <==> has_set(self.busy@, k) || in_seq(present@, k)
                &&& starts(out.1@, |k: K| in_seq(present@, k), self.busy@, self.idle@)
            },
    ))]
    fn review(self, present: Vec<K>) -> (Self, Vec<StartScan<K, S>>) {
        let Self { mut idle, mut busy } = self;
        let mut present = present;
        let mut started = Vec::new();
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost all = present@; let ghost were = busy@; let ghost stood = idle@; let ghost sound = ordered(&idle, &busy); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { if sound { assert(obeys_cmp::<&K>()); } }
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                sound ==> ordered(&idle, &busy),
                sound ==> forall|k: K| #[trigger] has_map(stood, k) && !has_set(busy@, k)
                    ==> has_map(idle@, k) && map_at(idle@, k) == map_at(stood, k),
                sound ==> forall|k: K| #[trigger] in_seq(present@, k) ==> in_seq(all, k),
                sound ==> forall|k: K| #[trigger] in_seq(all, k) ==> in_seq(present@, k) || has_set(busy@, k),
                sound ==> forall|k: K| #[trigger] has_set(busy@, k) ==> has_set(were, k) || in_seq(all, k),
                sound ==> forall|k: K| #[trigger] has_set(were, k) ==> has_set(busy@, k),
                sound ==> starts(started@, |k: K| has_set(busy@, k) && in_seq(all, k), were, stood),
            decreases present.len(),
        ))]
        while !present.is_empty() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost listed = present@; let ghost ran = busy; let ghost before_idle = idle; let ghost begun = started@; }
            let pool = present.pop().unwrap();
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof_decl! { let ghost taken = pool; }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                if sound { assert(obeys_cmp::<&K>()); }
                assert(listed =~= present@.push(taken));
                assert(listed[listed.len() - 1] == taken);
                if sound {
                    assert(in_seq(listed, taken)) by { same_refl(taken); assert(same(taken, listed[listed.len() - 1])); }
                    assert forall|k: K| #[trigger] in_seq(listed, k) implies in_seq(present@, k) || same(k, taken) by {
                        let i = choose|i: int| 0 <= i < listed.len() && same(k, listed[i]);
                        if i < present@.len() { assert(same(k, present@[i])); }
                    }
                    assert forall|k: K| #[trigger] in_seq(present@, k) implies in_seq(listed, k) by {
                        let i = choose|i: int| 0 <= i < present@.len() && same(k, present@[i]);
                        assert(same(k, listed[i]));
                    }
                }
            }
            if !busy.contains(&pool) {
                let scan = idle.remove(&pool).unwrap_or_default();
                let name = pool.clone();
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { if sound { assert(cloned(taken, name)); assert(same(taken, name)); } }
                busy.insert(name);
                started.push(StartScan { pool, scan });
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if sound {
                        assert(!has_set(ran@, taken));
                        assert(forall|key: K| #[trigger] ran@.contains(key) ==> !same(name, key)) by {
                            assert forall|key: K| #[trigger] ran@.contains(key) implies !same(name, key) by {
                                if same(name, key) { same_trans(taken, name, key); assert(same(taken, key)); }
                            }
                        }
                        assert(busy@ == ran@.insert(name));
                        assert forall|k: K| #[trigger] has_set(busy@, k) == (has_set(ran@, k) || same(k, taken)) by {
                            if same(k, taken) { same_trans(k, taken, name); assert(same(k, name) && busy@.contains(name)); }
                            else if has_set(busy@, k) {
                                let key = choose|key: K| #[trigger] busy@.contains(key) && same(k, key);
                                if key == name { same_sym(taken, name); same_trans(k, name, taken); assert(same(k, taken)); }
                                assert(ran@.contains(key));
                            } else if has_set(ran@, k) {
                                let key = choose|key: K| #[trigger] ran@.contains(key) && same(k, key);
                                assert(busy@.contains(key));
                            }
                        }
                        assert forall|k: K| #[trigger] has_set(busy@, k) implies has_set(were, k) || in_seq(all, k) by {
                            if same(k, taken) {
                                assert(in_seq(all, taken));
                                let idx = choose|idx: int| 0 <= idx < all.len() && same(taken, #[trigger] all[idx]);
                                same_trans(k, taken, all[idx]);
                                assert(in_seq(all, k));
                            }
                        }
                        if has_map(before_idle@, taken) {
                            let key = choose|key: K| #[trigger] before_idle@.contains_key(key) && same(taken, key);
                            one_map_place(before_idle, taken, key);
                            assert(idle@ == before_idle@.remove(key));
                            assert(scan == map_at(before_idle@, taken));
                        }
                        assert forall|k: K| #[trigger] has_map(stood, k) && !has_set(busy@, k)
                            implies has_map(idle@, k) && map_at(idle@, k) == map_at(stood, k) by {
                            assert(!has_set(ran@, k) && !same(k, taken));
                            assert(has_map(before_idle@, k) && map_at(before_idle@, k) == map_at(stood, k));
                            let key = choose|key: K| #[trigger] before_idle@.contains_key(key) && same(k, key);
                            one_map_place(before_idle, k, key);
                            if has_map(before_idle@, taken) {
                                let tkey = choose|tkey: K| #[trigger] before_idle@.contains_key(tkey) && same(taken, tkey);
                                if tkey == key { same_sym(taken, key); same_trans(k, key, taken); }
                            }
                            assert(idle@.contains_key(key));
                            one_map_place(idle, k, key);
                        }
                        assert(started@[begun.len() as int].pool == taken);
                        assert forall|i: int, j: int| 0 <= i < j < started@.len()
                            implies !same((#[trigger] started@[i]).pool, (#[trigger] started@[j]).pool) by {
                            if j == begun.len() as int {
                                assert(has_set(ran@, begun[i].pool));
                                if same(begun[i].pool, taken) {
                                    let key = choose|key: K| #[trigger] ran@.contains(key) && same(begun[i].pool, key);
                                    same_sym(begun[i].pool, taken);
                                    same_trans(taken, begun[i].pool, key);
                                    assert(has_set(ran@, taken));
                                }
                            }
                        }
                        assert forall|k: K| #[trigger] has_set(busy@, k) && in_seq(all, k) && !has_set(were, k)
                            implies exists|i: int| 0 <= i < started@.len() && same((#[trigger] started@[i]).pool, k) by {
                            if !same(k, taken) {
                                let seen = |k: K| has_set(ran@, k) && in_seq(all, k);
                                assert(seen(k));
                                let i = choose|i: int| 0 <= i < begun.len() && same((#[trigger] begun[i]).pool, k);
                                assert(started@[i] == begun[i]);
                            } else {
                                same_sym(k, taken);
                                assert(same(started@[begun.len() as int].pool, k));
                            }
                        }
                        assert forall|i: int| 0 <= i < begun.len() implies has_set(ran@, (#[trigger] begun[i]).pool) by {}
                        same_refl(taken);
                    }
                }
            } else {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if sound {
                        assert forall|k: K| #[trigger] in_seq(all, k) implies in_seq(present@, k) || has_set(busy@, k) by {
                            if same(k, taken) {
                                let key = choose|key: K| #[trigger] ran@.contains(key) && same(taken, key);
                                same_trans(k, taken, key);
                                assert(has_set(busy@, k));
                            }
                        }
                    }
                }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            if sound {
                let taken = |k: K| has_set(busy@, k) && in_seq(all, k);
                assert forall|k: K| #[trigger] in_seq(all, k) implies has_set(busy@, k) by { assert(!in_seq(present@, k)); }
                assert forall|i: int| 0 <= i < started@.len() implies in_seq(all, (#[trigger] started@[i]).pool) by {
                    assert(taken(started@[i].pool));
                }
                assert forall|k: K| #[trigger] in_seq(all, k) && !has_set(were, k)
                    implies exists|i: int| 0 <= i < started@.len() && same((#[trigger] started@[i]).pool, k) by { assert(taken(k)); }
            }
        }
        (Self { idle: BTreeMap::new(), busy }, started)
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<K: Ord + Clone, S: Default> ActorCore<PoolNews<K, S>, StartScan<K, S>> for AttachTurns<K, S> {
    fn step(self, message: PoolNews<K, S>) -> (Self, Vec<StartScan<K, S>>) {
        match message {
            PoolNews::Review(present) => {
                let out = self.review(present);
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|running: Multiset<StartScan<K, S>>| #[trigger] self.holds(running)
                        implies out.0.holds(running.add(out.1@.to_multiset())) by {
                        reviewed(self, running, present@, out.0, out.1@);
                    }
                }
                out
            }
            PoolNews::Scanned { pool, scan } => {
                let Self { mut idle, mut busy } = self;
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost before_busy = busy; let ghost before_idle = idle; let ghost given = pool; }
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { if named::<K>() { assert(obeys_cmp::<&K>()); } }
                if busy.remove(&pool) {
                    idle.insert(pool, scan);
                }
                let out = (Self { idle, busy }, Vec::new());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|running: Multiset<StartScan<K, S>>, done: StartScan<K, S>|
                        #[trigger] self.holds(running) && running.count(done) > 0 && #[trigger] Self::answers(done, message)
                        implies out.0.holds(running.remove(done).add(out.1@.to_multiset())) by {
                        assert(has_set(before_busy@, done.pool));
                        let key = choose|key: K| #[trigger] before_busy@.contains(key) && same(done.pool, key);
                        same_trans(given, done.pool, key);
                        same_sym(given, key);
                        assert(same(given, key));
                        one_set_place(before_busy, given, key);
                        assert(out.0.busy@ == before_busy@.remove(key));
                        assert forall|other: K| #[trigger] before_idle@.contains_key(other) implies !same(given, other) by {
                            same_refl(other);
                            assert(has_map(before_idle@, other));
                            assert(!has_set(before_busy@, other));
                            if same(given, other) {
                                same_sym(given, other);
                                same_trans(other, given, key);
                                assert(has_set(before_busy@, other));
                            }
                        }
                        assert forall|k: K| #[trigger] has_set(out.0.busy@, k) <==> has_set(before_busy@, k) && !same(k, done.pool) by {
                            if has_set(out.0.busy@, k) {
                                let other = choose|other: K| #[trigger] out.0.busy@.contains(other) && same(k, other);
                                assert(before_busy@.contains(other) && other != key);
                                if same(k, done.pool) {
                                    same_sym(k, done.pool);
                                    same_trans(given, done.pool, k);
                                    same_trans(given, k, other);
                                    assert(same(given, other));
                                }
                            } else if has_set(before_busy@, k) && !same(k, done.pool) {
                                let other = choose|other: K| #[trigger] before_busy@.contains(other) && same(k, other);
                                if other == key { same_sym(done.pool, key); same_trans(k, key, done.pool); assert(same(k, done.pool)); }
                                assert(out.0.busy@.contains(other));
                            }
                        }
                        assert forall|k: K| #[trigger] has_map(out.0.idle@, k) <==> has_map(before_idle@, k) || same(k, done.pool) by {
                            if has_map(before_idle@, k) {
                                let other = choose|other: K| #[trigger] before_idle@.contains_key(other) && same(k, other);
                                assert(!same(given, other));
                                assert(out.0.idle@.contains_key(other));
                            } else if same(k, done.pool) {
                                same_sym(given, done.pool);
                                same_trans(k, done.pool, given);
                                assert(same(k, given));
                                assert(out.0.idle@.contains_key(given));
                            } else if has_map(out.0.idle@, k) {
                                let other = choose|other: K| #[trigger] out.0.idle@.contains_key(other) && same(k, other);
                                if other == given { same_trans(k, given, done.pool); assert(same(k, done.pool)); }
                                assert(before_idle@.contains_key(other));
                            }
                        }
                        scanned(self, running, done, out.0, out.1@);
                    }
                }
                out
            }
        }
    }
}

#[cfg(test)]
mod tests;
