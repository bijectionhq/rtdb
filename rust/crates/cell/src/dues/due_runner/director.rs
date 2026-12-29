//! Which due shards a node serves: when the directory is read, which shard waits for a node slot, and which worker is
//! revoked.
//!
//! One directory read runs at a time, and what asks for one meanwhile is answered by the next. One wait for a node slot
//! runs while a shard is pending, and it is withdrawn when none is. A shard has one worker from the slot it was given
//! until that worker returned: a revoked worker keeps its shard, so no second one starts beside a fire that still drains.
//! After a stop nothing is read, waited for or served anew.
//!
//! `verification/verus/due_director` covers those counts and the grant decisions for each held or pending shard.
//! [`review`] bounds revocations by the held workers. The step checks again that a shard is free before serving it.
//! `verification/tla/Director` checks that an owned shard keeps being served and that a stop drains.

#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, VecDeque};

use rtdb_effects::actor::{contract::{ActorCore, Law}, passes::{PassNews, Passes}};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::obeys_eq_spec_properties,
    multiset::Multiset,
    prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec}, iter::IteratorSpec},
};

/// The wait for a node slot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum Admission {
    Idle,
    Waiting,
    /// Its withdrawal started, and its answer is still to come.
    Withdrawing,
}

/// `K` names a shard, and `H` is what its last worker leaves for its next one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Director<K, H> {
    reads: Passes,
    admission: Admission,
    /// The shards with a worker, revoked or not, and whether each was given out as one that may split.
    held: BTreeMap<K, bool>,
    /// The owned shards without a worker, in the order in which they get one.
    pending: VecDeque<(K, bool)>,
    hints: BTreeMap<K, H>,
}

/// `S` is a node slot.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DirectorNews<K, H, S> {
    /// It is time to read the directory.
    Review,
    /// The directory read ended with the shards that this node owns, or without an answer.
    Listed(Option<Vec<(K, bool)>>),
    Admitted(S),
    /// The wait for a slot ended without one.
    Withdrawn,
    /// The worker of `shard` ended, however it did.
    Returned { shard: K, hints: H },
    /// A withdrawal or a revocation was carried out.
    Carried,
    Stop,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DirectorStart<K, H, S> {
    Read,
    Admit,
    Withdraw,
    Serve { shard: K, split: bool, slot: S, hints: H },
    /// Tell the worker of the shard to start no further fire.
    Revoke(K),
}

#[cfg(not(verus_keep_ghost))]
impl<K: Ord + Clone, H: Default, S> Law<DirectorNews<K, H, S>, DirectorStart<K, H, S>> for Director<K, H> {}

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {
        vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures,
        vstd::laws_cmp::lemma_ref_obeys_cmp_spec,
    };

    /// Two shard names compare equal under the key order.
    pub(super) open spec fn same<K: Ord>(a: K, b: K) -> bool { a.cmp_spec(&b) is Equal }

    proof fn comparison<K: Ord>()
        requires obeys_cmp::<K>(),
        ensures
            forall|a: K| #[trigger] same(a, a),
            forall|a: K, b: K| #[trigger] same(a, b) ==> same(b, a),
            forall|a: K, b: K, c: K| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
    {
        reveal(obeys_cmp_ord);
        reveal(obeys_cmp_partial_ord);
        reveal(obeys_eq_spec_properties);
        reveal(obeys_partial_cmp_spec_properties);
        assert forall|a: K, b: K| #[trigger] same(a, b) == a.eq_spec(&b) by {
            assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)));
        }
        assert forall|a: K| #[trigger] same(a, a) by {
            assert(a.partial_cmp_spec(&a) == Some(a.cmp_spec(&a)));
        }
    }

    /// The premise about the type of a shard's name: its order is lawful, and a clone compares equal to what it was cloned
    /// from.
    pub(super) open spec fn named<K: Ord + Clone>() -> bool {
        &&& obeys_cmp::<K>()
        &&& forall|a: K, b: K| #[trigger] cloned(a, b) ==> same(a, b)
    }

    /// Whether `held` holds an entry for `k` under its order's equivalence.
    pub(super) open spec fn has<K: Ord>(held: Map<K, bool>, k: K) -> bool {
        exists|key: K| #[trigger] held.contains_key(key) && same(k, key)
    }

    proof fn one_place<K: Ord, V>(map: BTreeMap<K, V>, key: K, held: K)
        requires obeys_cmp::<K>(), btree_map_inv(&map), map@.contains_key(held), same(key, held),
        ensures forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) ==> other == held,
    {
        comparison::<K>();
        assert(same(held, key));
        assert forall|other: K| #[trigger] map@.contains_key(other) && same(key, other) implies other == held by {
            assert(same(held, other));
        }
    }

    pub(super) open spec fn one(is: bool) -> int { if is { 1 } else { 0 } }

    /// How many of `effects` are of the kind `f`.
    pub(super) open spec fn tally<E>(effects: Multiset<E>, f: spec_fn(E) -> bool) -> int { effects.filter(f).len() as int }

    pub(super) open spec fn reads<K, H, S>() -> spec_fn(DirectorStart<K, H, S>) -> bool {
        |e: DirectorStart<K, H, S>| e is Read
    }

    pub(super) open spec fn admits<K, H, S>() -> spec_fn(DirectorStart<K, H, S>) -> bool {
        |e: DirectorStart<K, H, S>| e is Admit
    }

    pub(super) open spec fn serves<K: Ord, H, S>(k: K) -> spec_fn(DirectorStart<K, H, S>) -> bool {
        |e: DirectorStart<K, H, S>| e matches DirectorStart::Serve { shard, .. } && same(shard, k)
    }

    pub(super) open spec fn returns<K: Ord, H, S>(message: DirectorNews<K, H, S>, k: K) -> bool {
        message matches DirectorNews::Returned { shard, .. } && same(shard, k)
    }

    broadcast proof fn tally_of_none<E>(f: spec_fn(E) -> bool)
        ensures #[trigger] tally(Seq::<E>::empty().to_multiset(), f) == 0,
    {
        assert(Seq::<E>::empty().to_multiset().len() == 0);
        assert(Seq::<E>::empty().to_multiset().filter(f) =~= Multiset::empty()) by {
            assert forall|e: E| Seq::<E>::empty().to_multiset().filter(f).count(e) == 0 by {
                assert(Seq::<E>::empty().to_multiset().count(e) <= Seq::<E>::empty().to_multiset().len());
            }
        }
    }

    broadcast proof fn tally_of_sum<E>(a: Multiset<E>, b: Multiset<E>, f: spec_fn(E) -> bool)
        ensures #[trigger] tally(a.add(b), f) == tally(a, f) + tally(b, f),
    {
        assert(a.add(b).filter(f) =~= a.filter(f).add(b.filter(f)));
    }

    proof fn tally_without<E>(a: Multiset<E>, e: E, f: spec_fn(E) -> bool)
        requires a.count(e) > 0,
        ensures tally(a.remove(e), f) == tally(a, f) - one(f(e)),
    {
        if f(e) {
            assert(a.remove(e).filter(f) =~= a.filter(f).remove(e));
            assert(Multiset::singleton(e).subset_of(a.filter(f)));
        } else {
            assert(a.remove(e).filter(f) =~= a.filter(f));
        }
    }

    broadcast proof fn tally_of_push<E>(s: Seq<E>, e: E, f: spec_fn(E) -> bool)
        ensures #[trigger] tally(s.push(e).to_multiset(), f) == tally(s.to_multiset(), f) + one(f(e)),
    {
        assert(s.push(e).to_multiset() =~= s.to_multiset().insert(e));
        let m = s.to_multiset().insert(e);
        assert(m.count(e) > 0);
        tally_without(m, e, f);
        assert(m.remove(e) =~= s.to_multiset());
    }

    impl<K: Ord + Clone, H> Director<K, H> {
        pub(super) closed spec fn sound(&self) -> bool {
            &&& named::<K>()
            &&& btree_map_inv(&self.held)
            &&& self.reads.ending() ==> self.pending@.len() == 0
        }

        pub(super) closed spec fn at_first(&self) -> bool {
            self.reads.runs() == 0 && self.admission is Idle && self.held@ == Map::<K, bool>::empty()
        }

        /// What is known of the state when `message` answers a running effect.
        pub(super) closed spec fn expects<S>(&self, message: DirectorNews<K, H, S>) -> bool {
            &&& message is Listed ==> self.reads.runs() == 1
            &&& message is Admitted || message is Withdrawn ==> !(self.admission is Idle)
            &&& message matches DirectorNews::Returned { shard, .. } ==> has(self.held@, shard)
        }

        /// `started` and the answer in `message` make up the difference between the two states.
        pub(super) closed spec fn balances<S>(
            &self, message: DirectorNews<K, H, S>, after: &Self, started: Multiset<DirectorStart<K, H, S>>,
        ) -> bool {
            &&& after.reads.runs() == self.reads.runs() - one(message is Listed) + tally(started, reads())
            &&& one(!(after.admission is Idle))
                == one(!(self.admission is Idle)) - one(message is Admitted || message is Withdrawn) + tally(started, admits())
            &&& forall|k: K| tally(started, #[trigger] serves(k))
                == one(has(after.held@, k)) - one(has(self.held@, k)) + one(returns(message, k))
        }
    }

    impl<K: Ord + Clone, H: Default, S> Law<DirectorNews<K, H, S>, DirectorStart<K, H, S>> for Director<K, H> {
        closed spec fn holds(&self, running: Multiset<DirectorStart<K, H, S>>) -> bool {
            &&& self.sound()
            &&& tally(running, reads()) == self.reads.runs()
            &&& tally(running, admits()) == one(!(self.admission is Idle))
            &&& forall|k: K| tally(running, #[trigger] serves(k)) == one(has(self.held@, k))
        }

        closed spec fn arrives(message: DirectorNews<K, H, S>) -> bool { message is Review || message is Stop }

        closed spec fn answers(effect: DirectorStart<K, H, S>, message: DirectorNews<K, H, S>) -> bool {
            match effect {
                DirectorStart::Read => message is Listed,
                DirectorStart::Admit => message is Admitted || message is Withdrawn,
                DirectorStart::Withdraw | DirectorStart::Revoke(_) => message is Carried,
                DirectorStart::Serve { shard, .. } => returns(message, shard),
            }
        }
    }

    pub(super) proof fn nothing_runs_at_first<K: Ord + Clone, H: Default, S>(director: &Director<K, H>)
        requires director.sound(), director.at_first(),
        ensures <Director<K, H> as Law<DirectorNews<K, H, S>, DirectorStart<K, H, S>>>::holds(director, Multiset::empty()),
    {
        assert forall|f: spec_fn(DirectorStart<K, H, S>) -> bool| #[trigger] tally(Multiset::empty(), f) == 0 by {
            assert(Multiset::<DirectorStart<K, H, S>>::empty().filter(f) =~= Multiset::empty());
        }
    }

    /// What the invariant is for: one directory read, one wait for a slot and one worker for each shard at a time.
    pub(super) proof fn one_of_each<K: Ord + Clone, H: Default, S>(
        director: &Director<K, H>, running: Multiset<DirectorStart<K, H, S>>,
    )
        requires director.holds(running),
        ensures
            tally(running, reads()) <= 1,
            tally(running, admits()) <= 1,
            forall|k: K| tally(running, #[trigger] serves(k)) <= 1,
    {
    }
}

/// A lost shard or changed split permission revokes the worker, which still holds its slot until it returns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> listed != Some(split),
))]
fn revokes_worker(split: bool, listed: Option<bool>) -> bool {
    match listed {
        Some(current) => current != split,
        None => true,
    }
}

/// A pending shard keeps its place under either grant and takes the new split permission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> listed is Some,
        out ==> listed == Some(*final(split)),
        !out ==> *final(split) == *old(split),
))]
fn refresh_pending(split: &mut bool, listed: Option<bool>) -> bool {
    match listed {
        Some(current) => {
            *split = current;
            true
        }
        None => false,
    }
}

/// Takes up the shards that this node owns now, and answers the held ones whose grant they do not match any more.
///
/// A pending shard keeps its place and takes the split bit that was read. A new or returning one goes behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() <= held.len(),
        named::<K>() && btree_map_inv(held) ==>
            forall|i: int| 0 <= i < out@.len() ==> has(held@, #[trigger] out@[i]),
))]
pub(super) fn review<K: Ord + Clone, H>(
    held: &BTreeMap<K, bool>, pending: &mut VecDeque<(K, bool)>, hints: &mut BTreeMap<K, H>, listed: Vec<(K, bool)>,
) -> Vec<K> {
    let mut owned = BTreeMap::new();
    let mut grants = listed.into_iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant IteratorSpec::decrease(&grants) is Some,
        decreases IteratorSpec::decrease(&grants)->Some_0,
    ))]
    while let Some((shard, split)) = grants.next() {
        owned.insert(shard, split);
    }

    let mut revoked = Vec::new();
    let mut workers = held.iter();
    let mut left = held.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            revoked@.len() + left <= held.len(),
            named::<K>() && btree_map_inv(held) ==> {
                &&& forall|i: int| 0 <= i < revoked@.len() ==> has(held@, #[trigger] revoked@[i])
                &&& forall|i: int| 0 <= i < workers.remaining().len() ==>
                    #[trigger] held@.contains_key(*workers.remaining()[i].0)
            },
        ensures
            revoked@.len() <= held.len(),
            named::<K>() && btree_map_inv(held) ==>
                forall|i: int| 0 <= i < revoked@.len() ==> has(held@, #[trigger] revoked@[i]),
        decreases left,
    ))]
    while left != 0 {
        left -= 1;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rest = workers.remaining(); }
        let Some((shard, split)) = workers.next() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            if named::<K>() && btree_map_inv(held) {
                assert(shard == rest[0].0);
                assert(held@.contains_key(*rest[0].0));
                assert(held@.contains_key(*shard));
                assert forall|i: int| 0 <= i < workers.remaining().len() implies
                    #[trigger] held@.contains_key(*workers.remaining()[i].0) by {
                    assert(workers.remaining()[i] == rest[i + 1]);
                    assert(held@.contains_key(*rest[i + 1].0));
                }
            }
        }
        if revokes_worker(*split, owned.remove(shard)) {
            revoked.push(shard.clone());
            #[cfg(verus_keep_ghost)]
            proof! {
                if named::<K>() && btree_map_inv(held) {
                    comparison::<K>();
                    let name = revoked@.last();
                    assert(cloned(*shard, name));
                    assert(same(*shard, name));
                    assert(same(name, *shard));
                    assert(has(held@, name));
                }
            }
        }
    }

    let mut stale = Vec::new();
    let mut saved = hints.keys();
    let mut left = hints.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(decreases left,))]
    while left != 0 {
        left -= 1;
        let Some(shard) = saved.next() else { break };
        if !owned.contains_key(shard) {
            stale.push(shard.clone());
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(decreases stale.len(),))]
    while let Some(shard) = stale.pop() {
        hints.remove(&shard);
    }

    let mut queue = VecDeque::with_capacity(owned.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(decreases pending.len(),))]
    while let Some((shard, mut split)) = pending.pop_front() {
        if refresh_pending(&mut split, owned.remove(&shard)) {
            queue.push_back((shard, split));
        }
    }
    let mut newcomers = owned.iter();
    let mut left = owned.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(decreases left,))]
    while left != 0 {
        left -= 1;
        let Some((shard, split)) = newcomers.next() else { break };
        queue.push_back((shard.clone(), *split));
    }
    *pending = queue;
    revoked
}

/// A directory read where one starts, then one revocation per shard in reverse review order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == one(read) + revoked@.len(),
        read ==> out@[0] is Read,
        forall|i: int| one(read) <= i < out@.len() ==>
            #[trigger] out@[i] == DirectorStart::Revoke(revoked@[out@.len() - 1 - i]),
        tally(out@.to_multiset(), reads()) == one(read),
        tally(out@.to_multiset(), admits()) == 0,
        forall|k: K| tally(out@.to_multiset(), #[trigger] serves(k)) == 0,
))]
fn starts<K: Ord, H, S>(read: bool, revoked: Vec<K>) -> Vec<DirectorStart<K, H, S>> {
    #[cfg(verus_keep_ghost)]
    proof! { broadcast use {tally_of_none, tally_of_push}; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost requested = revoked@; }
    let mut revoked = revoked;
    let mut started = Vec::new();
    if read {
        started.push(DirectorStart::Read);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            started@.len() + revoked@.len() == one(read) + requested.len(),
            one(read) <= started@.len(),
            read ==> started@[0] is Read,
            forall|i: int| 0 <= i < revoked@.len() ==> #[trigger] revoked@[i] == requested[i],
            forall|i: int| one(read) <= i < started@.len() ==>
                #[trigger] started@[i] == DirectorStart::Revoke(requested[one(read) + requested.len() - 1 - i]),
            tally(started@.to_multiset(), reads()) == one(read),
            tally(started@.to_multiset(), admits()) == 0,
            forall|k: K| tally(started@.to_multiset(), #[trigger] serves(k)) == 0,
        decreases revoked.len(),
    ))]
    while !revoked.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! { broadcast use tally_of_push; }
        let shard = revoked.pop().unwrap();
        started.push(DirectorStart::Revoke(shard));
    }
    started
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord + Clone, H: Default> Director<K, H> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            named::<K>() ==> out.sound(),
            out.at_first(),
    ))]
    pub(super) fn new() -> Self {
        Self {
            reads: Passes::Resting, admission: Admission::Idle,
            held: BTreeMap::new(), pending: VecDeque::new(), hints: BTreeMap::new(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.sound() && self.expects(message)
                ==> out.0.sound() && self.balances(message, &out.0, out.1@.to_multiset()),
            self.sound() && self.reads.ending() ==> out.0.reads.ending(),
    ))]
    fn told<S>(self, message: DirectorNews<K, H, S>) -> (Self, Vec<DirectorStart<K, H, S>>) {
        #[cfg(verus_keep_ghost)]
        proof! { broadcast use {tally_of_none, tally_of_push}; }
        let Self { mut reads, mut admission, mut held, mut pending, mut hints } = self;
        let mut started = Vec::new();
        match message {
            DirectorNews::Review => {
                let (next, read) = reads.turn(PassNews::Due);
                reads = next;
                started = starts(read, Vec::new());
            }
            DirectorNews::Listed(listed) => {
                let (next, read) = reads.turn(PassNews::Ended);
                reads = next;
                let mut revoked = Vec::new();
                if !reads.is_ending() {
                    if let Some(listed) = listed {
                        revoked = review(&held, &mut pending, &mut hints, listed);
                    }
                }
                started = starts(read, revoked);
            }
            DirectorNews::Admitted(slot) => {
                admission = Admission::Idle;
                if let Some((shard, split)) = pending.pop_front() {
                    #[cfg(verus_keep_ghost)]
                    proof! { if self.sound() { comparison::<K>(); assert(obeys_cmp::<&K>()); } }
                    if !held.contains_key(&shard) {
                        #[cfg(verus_keep_ghost)]
                        proof_decl! { let ghost before = held; let ghost given = shard; }
                        let hints = hints.remove(&shard).unwrap_or_default();
                        let name = shard.clone();
                        #[cfg(verus_keep_ghost)]
                        proof! { if named::<K>() { assert(cloned(given, name)); assert(same(given, name)); } }
                        held.insert(name, split);
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            if self.sound() {
                                assert(!(has(before@, given)));
                                assert(forall|key: K| #[trigger] before@.contains_key(key) ==> !same(name, key)) by {
                                    assert forall|key: K| #[trigger] before@.contains_key(key) implies !same(name, key) by {
                                        if same(name, key) { assert(same(given, key)); }
                                    }
                                }
                                assert(held@ == before@.insert(name, split));
                                assert forall|k: K| has(held@, k) == (has(before@, k) || same(given, k)) by {
                                    if same(given, k) {
                                        assert(same(k, name));
                                        assert(held@.contains_key(name));
                                    } else if has(held@, k) {
                                        let key = choose|key: K| #[trigger] held@.contains_key(key) && same(k, key);
                                        if key == name { assert(same(given, k)); }
                                        assert(before@.contains_key(key));
                                    } else if has(before@, k) {
                                        let key = choose|key: K| #[trigger] before@.contains_key(key) && same(k, key);
                                        assert(held@.contains_key(key));
                                    }
                                }
                                assert forall|k: K| same(given, k) implies !(has(before@, k)) by {
                                    if has(before@, k) {
                                        let key = choose|key: K| #[trigger] before@.contains_key(key) && same(k, key);
                                        assert(same(given, key));
                                    }
                                }
                            }
                        }
                        started.push(DirectorStart::Serve { shard, split, slot, hints });
                    }
                }
            }
            DirectorNews::Withdrawn => admission = Admission::Idle,
            DirectorNews::Returned { shard, hints: left } => {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost before = held; let ghost given = shard; }
                #[cfg(verus_keep_ghost)]
                proof! { if self.sound() { comparison::<K>(); assert(obeys_cmp::<&K>()); } }
                held.remove(&shard);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if self.sound() && has(before@, given) {
                        let key = choose|key: K| #[trigger] before@.contains_key(key) && same(given, key);
                        one_place(before, given, key);
                        assert(held@ == before@.remove(key));
                        assert forall|k: K| has(held@, k) == (has(before@, k) && !same(given, k)) by {
                            if has(held@, k) {
                                let other = choose|other: K| #[trigger] held@.contains_key(other) && same(k, other);
                                assert(before@.contains_key(other) && other != key);
                                if same(given, k) { assert(same(given, other)); }
                            } else if has(before@, k) && !same(given, k) {
                                let other = choose|other: K| #[trigger] before@.contains_key(other) && same(k, other);
                                if other == key { assert(same(given, k)); }
                                assert(held@.contains_key(other));
                            }
                        }
                        assert forall|k: K| same(given, k) implies has(before@, k) by {
                            assert(same(k, key));
                        }
                    }
                }
                hints.insert(shard, left);
            }
            DirectorNews::Carried => {}
            DirectorNews::Stop => {
                let (next, _) = reads.turn(PassNews::Stop);
                reads = next;
                pending = VecDeque::new();
            }
        }
        #[allow(clippy::len_zero)]
        let wanted = pending.len() != 0;
        admission = match (admission, wanted) {
            (Admission::Idle, true) => {
                started.push(DirectorStart::Admit);
                Admission::Waiting
            }
            (Admission::Waiting, false) => {
                started.push(DirectorStart::Withdraw);
                Admission::Withdrawing
            }
            (Admission::Idle, false) => Admission::Idle,
            (Admission::Waiting, true) => Admission::Waiting,
            (Admission::Withdrawing, _) => Admission::Withdrawing,
        };
        (Self { reads, admission, held, pending, hints }, started)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord + Clone, H: Default, S> ActorCore<DirectorNews<K, H, S>, DirectorStart<K, H, S>> for Director<K, H> {
    fn step(self, message: DirectorNews<K, H, S>) -> (Self, Vec<DirectorStart<K, H, S>>) {
        let out = self.told(message);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use tally_of_sum;
            let started = out.1@.to_multiset();
            assert forall|running: Multiset<DirectorStart<K, H, S>>|
                #[trigger] self.holds(running) && Self::arrives(message) implies out.0.holds(running.add(started)) by {
                assert(self.expects(message));
                assert forall|k: K| tally(running.add(started), #[trigger] serves(k)) == one(has(out.0.held@, k)) by {
                    assert(tally(running, serves(k)) == one(has(self.held@, k)));
                }
            }
            assert forall|running: Multiset<DirectorStart<K, H, S>>, done: DirectorStart<K, H, S>|
                #[trigger] self.holds(running) && running.count(done) > 0 && #[trigger] Self::answers(done, message)
                implies out.0.holds(running.remove(done).add(started)) by {
                comparison::<K>();
                tally_without(running, done, reads());
                tally_without(running, done, admits());
                match message {
                    DirectorNews::Returned { shard, .. } => {
                        tally_without(running, done, serves(shard));
                        assert(tally(running, serves(shard)) == one(has(self.held@, shard)));
                    }
                    _ => {}
                }
                assert(self.expects(message));
                assert forall|k: K| tally(running.remove(done).add(started), #[trigger] serves(k))
                    == one(has(out.0.held@, k)) by {
                    tally_without(running, done, serves(k));
                    assert(tally(running, serves(k)) == one(has(self.held@, k)));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests;
