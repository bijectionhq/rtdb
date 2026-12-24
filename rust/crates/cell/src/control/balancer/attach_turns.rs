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
#[cfg(verus_keep_ghost)]
use rtdb_effects::actor::contract::Law;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, multiset::Multiset, prelude::*, std_specs::btree::*,
};

/// The pools between scans, with where each scan stands, and the pools that are being scanned.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub(super) struct AttachTurns<K, S> {
    idle: BTreeMap<K, S>,
    busy: BTreeSet<K>,
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub(super) enum PoolNews<K, S> {
    /// It is time to scan, and these pools are present.
    Review(Vec<K>),
    /// The scan of `pool` ended, and the next one goes on from `scan`.
    Scanned { pool: K, scan: S },
}

/// Scan `pool` once, from where `scan` stands.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub(super) struct StartScan<K, S> {
    pub(super) pool: K,
    pub(super) scan: S,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The premise about the type of a pool's name: its order is a total order whose equality is equality, and a clone is
    /// equal to what it was cloned from.
    pub(super) open spec fn named<K: Ord + Clone>() -> bool {
        &&& obeys_cmp::<K>()
        &&& obeys_cmp_concrete_eq::<K>()
        &&& forall|a: K, b: K| #[trigger] cloned(a, b) ==> a == b
    }

    broadcast use {
        lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_map_remove_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq, lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq,
    };

    pub(super) closed spec fn ordered<K: Ord + Clone, S>(idle: &BTreeMap<K, S>, busy: &BTreeSet<K>) -> bool {
        named::<K>() && btree_map_inv(idle) && btree_set_inv(busy)
    }

    /// What `started` is, once the pools `seen` were taken up: one scan for each of them that was not busy, from where the
    /// last one stood.
    pub(super) open spec fn starts<K, S>(
        started: Seq<StartScan<K, S>>, seen: spec_fn(K) -> bool, busy: Set<K>, idle: Map<K, S>,
    ) -> bool {
        &&& forall|i: int, j: int| 0 <= i < j < started.len()
            ==> (#[trigger] started[i]).pool != (#[trigger] started[j]).pool
        &&& forall|i: int| 0 <= i < started.len() ==> {
            &&& seen((#[trigger] started[i]).pool)
            &&& !busy.contains(started[i].pool)
            &&& idle.contains_key(started[i].pool) ==> started[i].scan == idle[started[i].pool]
        }
        &&& forall|k: K| #[trigger] seen(k) && !busy.contains(k)
            ==> exists|i: int| 0 <= i < started.len() && (#[trigger] started[i]).pool == k
    }

    /// The running scans of a review are those from before and the started ones.
    proof fn counts<K, S>(running: Multiset<StartScan<K, S>>, started: Seq<StartScan<K, S>>, seen: spec_fn(K) -> bool, busy: Set<K>, idle: Map<K, S>)
        requires starts(started, seen, busy, idle),
        ensures
            forall|e: StartScan<K, S>| #[trigger] running.add(started.to_multiset()).count(e)
                == running.count(e) + if started.contains(e) { 1nat } else { 0nat },
    {
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        assert(started.no_duplicates());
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
            &&& forall|k: K| #[trigger] self.idle@.contains_key(k) ==> !self.busy@.contains(k)
            &&& forall|e: StartScan<K, S>| #[trigger] running.count(e) > 0 ==> running.count(e) == 1 && self.busy@.contains(e.pool)
            &&& forall|a: StartScan<K, S>, b: StartScan<K, S>|
                #[trigger] running.count(a) > 0 && #[trigger] running.count(b) > 0 && a.pool == b.pool ==> a == b
            &&& forall|k: K| #[trigger] self.busy@.contains(k)
                ==> exists|e: StartScan<K, S>| #[trigger] running.count(e) > 0 && e.pool == k
        }

        closed spec fn arrives(message: PoolNews<K, S>) -> bool { message is Review }

        closed spec fn answers(effect: StartScan<K, S>, message: PoolNews<K, S>) -> bool {
            message matches PoolNews::Scanned { pool, .. } && pool == effect.pool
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
    }

    proof fn reviewed<K: Ord + Clone, S: Default>(
        before: AttachTurns<K, S>, running: Multiset<StartScan<K, S>>, present: Seq<K>, after: AttachTurns<K, S>, started: Seq<StartScan<K, S>>,
    )
        requires
            before.holds(running), ordered(&after.idle, &after.busy), after.idle@ == Map::<K, S>::empty(),
            forall|k: K| #[trigger] after.busy@.contains(k) <==> before.busy@.contains(k) || present.contains(k),
            starts(started, |k: K| present.contains(k), before.busy@, before.idle@),
        ensures after.holds(running.add(started.to_multiset())),
    {
        let seen = |k: K| present.contains(k);
        counts(running, started, seen, before.busy@, before.idle@);
        let live = running.add(started.to_multiset());
        assert forall|e: StartScan<K, S>| #[trigger] live.count(e) > 0
            implies live.count(e) == 1 && after.busy@.contains(e.pool) by {
            if started.contains(e) {
                let i = choose|i: int| 0 <= i < started.len() && started[i] == e;
                assert(seen(started[i].pool));
                assert(running.count(e) == 0);
            }
        }
        assert forall|k: K| #[trigger] after.busy@.contains(k)
            implies exists|e: StartScan<K, S>| #[trigger] live.count(e) > 0 && e.pool == k by {
            if before.busy@.contains(k) {
                let e = choose|e: StartScan<K, S>| #[trigger] running.count(e) > 0 && e.pool == k;
                assert(live.count(e) > 0);
            } else {
                assert(seen(k));
                let i = choose|i: int| 0 <= i < started.len() && (#[trigger] started[i]).pool == k;
                assert(started.contains(started[i]));
                assert(live.count(started[i]) > 0);
            }
        }
        assert forall|a: StartScan<K, S>, b: StartScan<K, S>|
            #[trigger] live.count(a) > 0 && #[trigger] live.count(b) > 0 && a.pool == b.pool implies a == b by {
            if started.contains(a) { let i = choose|i: int| 0 <= i < started.len() && started[i] == a; assert(!before.busy@.contains(started[i].pool)); }
            if started.contains(b) { let i = choose|i: int| 0 <= i < started.len() && started[i] == b; assert(!before.busy@.contains(started[i].pool)); }
        }
    }

    proof fn scanned<K: Ord + Clone, S: Default>(
        before: AttachTurns<K, S>, running: Multiset<StartScan<K, S>>, done: StartScan<K, S>, after: AttachTurns<K, S>, started: Seq<StartScan<K, S>>,
    )
        requires
            before.holds(running), running.count(done) > 0, started.len() == 0, ordered(&after.idle, &after.busy),
            after.busy@ == before.busy@.remove(done.pool),
            forall|k: K| #[trigger] after.idle@.contains_key(k) <==> before.idle@.contains_key(k) || k == done.pool,
        ensures after.holds(running.remove(done).add(started.to_multiset())),
    {
        broadcast use vstd::seq_lib::group_to_multiset_ensures;
        let live = running.remove(done).add(started.to_multiset());
        assert(started =~= Seq::empty());
        assert(live =~= running.remove(done));
        assert forall|k: K| #[trigger] after.busy@.contains(k)
            implies exists|e: StartScan<K, S>| #[trigger] live.count(e) > 0 && e.pool == k by {
            let e = choose|e: StartScan<K, S>| #[trigger] running.count(e) > 0 && e.pool == k;
            assert(live.count(e) > 0);
        }
        assert forall|e: StartScan<K, S>| #[trigger] live.count(e) > 0
            implies live.count(e) == 1 && after.busy@.contains(e.pool) by { assert(running.count(e) > 0); }
        assert forall|a: StartScan<K, S>, b: StartScan<K, S>|
            #[trigger] live.count(a) > 0 && #[trigger] live.count(b) > 0 && a.pool == b.pool implies a == b by {
            assert(running.count(a) > 0 && running.count(b) > 0);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord + Clone, S: Default> AttachTurns<K, S> {
    /// No pool is known yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures named::<K>() ==> out.holds(Multiset::empty())))]
    pub(super) fn new() -> Self {
        Self { idle: BTreeMap::new(), busy: BTreeSet::new() }
    }

    /// Every present pool is busy afterwards, and the scans that start are those of the present pools that were not. Each
    /// goes on from where the last one of its pool stood.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            ordered(&self.idle, &self.busy) ==> {
                &&& ordered(&out.0.idle, &out.0.busy)
                &&& out.0.idle@ == Map::<K, S>::empty()
                &&& forall|k: K| #[trigger] out.0.busy@.contains(k) <==> self.busy@.contains(k) || present@.contains(k)
                &&& starts(out.1@, |k: K| present@.contains(k), self.busy@, self.idle@)
            },
    ))]
    fn review(self, present: Vec<K>) -> (Self, Vec<StartScan<K, S>>) {
        let Self { mut idle, mut busy } = self;
        let mut present = present;
        let mut started = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost all = present@; let ghost were = busy@; let ghost stood = idle@; let ghost sound = ordered(&idle, &busy); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                sound ==> ordered(&idle, &busy),
                sound ==> forall|k: K| #[trigger] stood.contains_key(k) && !busy@.contains(k)
                    ==> idle@.contains_key(k) && idle@[k] == stood[k],
                sound ==> forall|k: K| #[trigger] present@.contains(k) ==> all.contains(k),
                sound ==> forall|k: K| #[trigger] all.contains(k) ==> present@.contains(k) || busy@.contains(k),
                sound ==> forall|k: K| #[trigger] busy@.contains(k) ==> were.contains(k) || all.contains(k),
                sound ==> forall|k: K| #[trigger] were.contains(k) ==> busy@.contains(k),
                sound ==> starts(started@, |k: K| busy@.contains(k) && all.contains(k), were, stood),
            decreases present.len(),
        ))]
        while !present.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost listed = present@; let ghost ran = busy@; let ghost begun = started@; }
            let pool = present.pop().unwrap();
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost taken = pool; }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(listed =~= present@.push(taken));
                assert(listed[listed.len() - 1] == taken);
                assert(listed.contains(taken));
                assert forall|k: K| #[trigger] listed.contains(k) implies present@.contains(k) || k == taken by {
                    let i = choose|i: int| 0 <= i < listed.len() && listed[i] == k;
                    if i < present@.len() { assert(present@[i] == k); }
                }
                assert forall|k: K| #[trigger] present@.contains(k) implies listed.contains(k) by {
                    let i = choose|i: int| 0 <= i < present@.len() && present@[i] == k;
                    assert(listed[i] == k);
                }
            }
            if !busy.contains(&pool) {
                let scan = idle.remove(&pool).unwrap_or_default();
                let name = pool.clone();
                #[cfg(verus_keep_ghost)]
                proof! { if sound { assert(cloned(taken, name)); } }
                busy.insert(name);
                started.push(StartScan { pool, scan });
                #[cfg(verus_keep_ghost)]
                proof! {
                    if sound {
                        assert(busy@ == ran.insert(taken));
                        assert(started@[begun.len() as int].pool == taken);
                        assert forall|k: K| #[trigger] busy@.contains(k) && all.contains(k) && !were.contains(k)
                            implies exists|i: int| 0 <= i < started@.len() && (#[trigger] started@[i]).pool == k by {
                            if k != taken {
                                let seen = |k: K| ran.contains(k) && all.contains(k);
                                assert(seen(k));
                                let i = choose|i: int| 0 <= i < begun.len() && (#[trigger] begun[i]).pool == k;
                                assert(started@[i] == begun[i]);
                            }
                        }
                        assert forall|i: int| 0 <= i < begun.len() implies ran.contains((#[trigger] begun[i]).pool) by {}
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if sound {
                let taken = |k: K| busy@.contains(k) && all.contains(k);
                assert forall|k: K| #[trigger] all.contains(k) implies busy@.contains(k) by { assert(!present@.contains(k)); }
                assert forall|i: int| 0 <= i < started@.len() implies all.contains((#[trigger] started@[i]).pool) by {
                    assert(taken(started@[i].pool));
                }
                assert forall|k: K| #[trigger] all.contains(k) && !were.contains(k)
                    implies exists|i: int| 0 <= i < started@.len() && (#[trigger] started@[i]).pool == k by { assert(taken(k)); }
            }
        }
        (Self { idle: BTreeMap::new(), busy }, started)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord + Clone, S: Default> ActorCore<PoolNews<K, S>, StartScan<K, S>> for AttachTurns<K, S> {
    fn step(self, message: PoolNews<K, S>) -> (Self, Vec<StartScan<K, S>>) {
        match message {
            PoolNews::Review(present) => {
                let out = self.review(present);
                #[cfg(verus_keep_ghost)]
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
                if busy.remove(&pool) {
                    idle.insert(pool, scan);
                }
                let out = (Self { idle, busy }, Vec::new());
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|running: Multiset<StartScan<K, S>>, done: StartScan<K, S>|
                        #[trigger] self.holds(running) && running.count(done) > 0 && #[trigger] Self::answers(done, message)
                        implies out.0.holds(running.remove(done).add(out.1@.to_multiset())) by {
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
