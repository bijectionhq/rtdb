//! Who waits for an activation on a node, whose turn it is, and how many activations hold a slot.
//!
//! The databases take turns, and within one database the first that came is the first that goes. Each slot that comes free
//! gives one turn. A waiter keeps its turn until it is admitted, leaves, or passes it on because a pace stops it, and the turn
//! of one that leaves goes to the next.
//! What a request does beside another one's turn, and whether the budgets admit it, is decided in
//! `residency/admission_step.rs`. The Verus area `admission_queue` proves the steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Waiter {
    pub(super) database: u128,
    /// Higher than that of every waiter that came before.
    pub(super) id: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Queue {
    /// In the order in which they came.
    pub(super) waiting: Vec<Waiter>,
    /// The databases with a waiter, the next one first.
    pub(super) turns: Vec<u128>,
    /// The waiter whose turn it is.
    pub(super) granted: Option<u64>,
    /// The turns of slots that came free while another waiter had its turn.
    pub(super) owed: usize,
    pub(super) next: u64,
    /// The activations that hold a slot.
    pub(super) held: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn waits(waiting: Seq<Waiter>, database: u128) -> bool {
    exists|i: int| 0 <= i < waiting.len() && (#[trigger] waiting[i]).database == database
}

pub(super) open spec fn has(waiting: Seq<Waiter>, id: u64) -> bool {
    exists|i: int| 0 <= i < waiting.len() && (#[trigger] waiting[i]).id == id
}

/// The first waiter of `database` stands at `at`.
pub(super) open spec fn is_first(waiting: Seq<Waiter>, database: u128, at: int) -> bool {
    &&& 0 <= at < waiting.len()
    &&& waiting[at].database == database
    &&& forall|i: int| 0 <= i < at ==> (#[trigger] waiting[i]).database != database
}

/// `turns` with its first one last.
pub(super) open spec fn turned(turns: Seq<u128>) -> Seq<u128> { turns.remove(0).push(turns[0]) }

/// `from` without one place of `database`, or as it is.
pub(super) open spec fn drops_one(from: Seq<u128>, to: Seq<u128>, database: u128) -> bool {
    to == from || exists|t: int| 0 <= t < from.len() && from[t] == database && to == #[trigger] from.remove(t)
}

impl Queue {
    /// Every waiter stands once, and its database has exactly one place among the turns.
    pub(super) open spec fn is_placed(&self) -> bool {
        &&& forall|i: int, j: int| 0 <= i < j < self.waiting@.len() ==> (#[trigger] self.waiting@[i]).id < (#[trigger] self.waiting@[j]).id
        &&& forall|i: int| 0 <= i < self.waiting@.len() ==> (#[trigger] self.waiting@[i]).id < self.next
        &&& forall|i: int, j: int| 0 <= i < j < self.turns@.len() ==> #[trigger] self.turns@[i] != #[trigger] self.turns@[j]
        &&& forall|i: int| 0 <= i < self.turns@.len() ==> waits(self.waiting@, #[trigger] self.turns@[i])
        &&& forall|i: int| 0 <= i < self.waiting@.len() ==> self.turns@.contains((#[trigger] self.waiting@[i]).database)
    }

    /// The turn belongs to somebody who waits, and turns are owed only behind one.
    pub(super) open spec fn is_sound(&self) -> bool {
        &&& self.is_placed()
        &&& (self.granted matches Some(id) ==> has(self.waiting@, id))
        &&& (self.owed > 0 ==> self.granted is Some)
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Queue {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.is_sound(), out.waiting@.len() == 0, out.held == 0, out.next == 1))]
    pub(super) fn empty() -> Self {
        Self { waiting: Vec::new(), turns: Vec::new(), granted: None, owed: 0, next: 1, held: 0 }
    }

    /// Whether it is the turn of another waiter than `mine`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self.granted is Some && self.granted != mine))]
    pub(super) fn is_anothers_turn(&self, mine: Option<u64>) -> bool {
        match (self.granted, mine) {
            (Some(granted), Some(mine)) => granted != mine,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(at) ==> at < self.waiting@.len() && self.waiting@[at as int].id == id,
            out is None ==> !has(self.waiting@, id),
    ))]
    fn place_of(&self, id: u64) -> Option<usize> {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.waiting@.len(),
                forall|i: int| 0 <= i < at ==> (#[trigger] self.waiting@[i]).id != id,
            decreases self.waiting@.len() - at,
        ))]
        while at < self.waiting.len() {
            if self.waiting[at].id == id { return Some(at); }
            at += 1;
        }
        None
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(at) ==> is_first(self.waiting@, database, at as int),
            out is None ==> !waits(self.waiting@, database),
    ))]
    fn first_of(&self, database: u128) -> Option<usize> {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.waiting@.len(),
                forall|i: int| 0 <= i < at ==> (#[trigger] self.waiting@[i]).database != database,
            decreases self.waiting@.len() - at,
        ))]
        while at < self.waiting.len() {
            if self.waiting[at].database == database { return Some(at); }
            at += 1;
        }
        None
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(at) ==> at < self.turns@.len() && self.turns@[at as int] == database,
            out is None ==> forall|i: int| 0 <= i < self.turns@.len() ==> #[trigger] self.turns@[i] != database,
    ))]
    fn turn_of(&self, database: u128) -> Option<usize> {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.turns@.len(),
                forall|i: int| 0 <= i < at ==> #[trigger] self.turns@[i] != database,
            decreases self.turns@.len() - at,
        ))]
        while at < self.turns.len() {
            if self.turns[at] == database { return Some(at); }
            at += 1;
        }
        None
    }

    /// A request of `database` begins to wait, behind everyone who waits. `None` once the numbers have run out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_sound(),
        ensures
            final(self).is_sound(),
            out is None <==> old(self).next == u64::MAX,
            out is None ==> *final(self) == *old(self),
            out matches Some(id) ==> id == old(self).next && final(self).next == id + 1,
            out matches Some(id) ==> final(self).waiting@ == old(self).waiting@.push(Waiter { database, id }),
            final(self).turns@ == old(self).turns@ || final(self).turns@ == old(self).turns@.push(database),
            final(self).granted == old(self).granted, final(self).owed == old(self).owed, final(self).held == old(self).held,
    ))]
    pub(super) fn join(&mut self, database: u128) -> Option<u64> {
        if self.next == u64::MAX { return None; }
        let id = self.next;
        let first = self.first_of(database).is_none();
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.waiting@; let ghost order = self.turns@; }
        self.waiting.push(Waiter { database, id });
        self.next = id + 1;
        if first { self.turns.push(database); }
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = self.waiting@;
            assert(forall|i: int| 0 <= i < before.len() ==> now[i] == before[i]);
            assert(now[before.len() as int] == (Waiter { database, id }));
            assert forall|d: u128| waits(before, d) implies waits(now, d) by {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).database == d;
                assert(now[k].database == d);
            }
            assert(waits(now, database));
            assert forall|w: u64| has(before, w) implies has(now, w) by {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).id == w;
                assert(now[k].id == w);
            }
            assert forall|d: u128| order.contains(d) implies self.turns@.contains(d) by {
                let k = choose|k: int| 0 <= k < order.len() && order[k] == d;
                assert(self.turns@[k] == d);
            }
            if first {
                assert(self.turns@[order.len() as int] == database);
                assert forall|i: int| 0 <= i < order.len() implies #[trigger] order[i] != database by {
                    assert(waits(before, order[i]));
                }
            } else {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).database == database;
                assert(order.contains(before[k].database));
            }
        }
        Some(id)
    }

    /// Takes the waiter at `at` out. Whose turn it is stays as it was, so the caller settles that.
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(100))]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).is_placed(), at < old(self).waiting@.len(),
        ensures
            final(self).is_placed(),
            final(self).waiting@ == old(self).waiting@.remove(at as int),
            final(self).next == old(self).next,
            drops_one(old(self).turns@, final(self).turns@, old(self).waiting@[at as int].database),
            final(self).granted == old(self).granted, final(self).owed == old(self).owed, final(self).held == old(self).held,
            forall|id: u64| has(old(self).waiting@, id) && id != old(self).waiting@[at as int].id ==> has(final(self).waiting@, id),
    ))]
    fn take_out(&mut self, at: usize) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.waiting@; let ghost order = self.turns@; }
        let database = self.waiting[at].database;
        self.waiting.remove(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = self.waiting@;
            assert(forall|i: int| 0 <= i < now.len() ==> #[trigger] now[i] == if i < at { before[i] } else { before[i + 1] });
            assert forall|d: u128| waits(before, d) && d != database implies waits(now, d) by {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).database == d;
                assert(k != at);
                if k < at { assert(now[k].database == d); } else { assert(now[k - 1].database == d); }
            }
            assert forall|w: u64| has(before, w) && w != before[at as int].id implies has(now, w) by {
                let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).id == w;
                assert(k != at);
                if k < at { assert(now[k].id == w); } else { assert(now[k - 1].id == w); }
            }
            assert forall|i: int| 0 <= i < now.len() implies order.contains((#[trigger] now[i]).database) by {
                if i < at { assert(order.contains(before[i].database)); } else { assert(order.contains(before[i + 1].database)); }
            }
        }
        if self.first_of(database).is_none() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(order.contains(before[at as int].database)); }
            if let Some(turn) = self.turn_of(database) {
                self.turns.remove(turn);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let now = self.waiting@;
                    let left = self.turns@;
                    assert(left == order.remove(turn as int));
                    assert(forall|i: int| 0 <= i < left.len() ==> #[trigger] left[i] == if i < turn { order[i] } else { order[i + 1] });
                    assert forall|i: int| 0 <= i < left.len() implies waits(now, #[trigger] left[i]) by {
                        if i < turn { assert(waits(before, order[i])); } else { assert(waits(before, order[i + 1])); }
                        assert(left[i] != database);
                    }
                    assert forall|i: int| 0 <= i < now.len() implies left.contains((#[trigger] now[i]).database) by {
                        let d = now[i].database;
                        assert(waits(now, d));
                        assert(order.contains(d));
                        let k = choose|k: int| 0 <= k < order.len() && order[k] == d;
                        assert(k != turn);
                        if k < turn { assert(left[k] == d); } else { assert(left[k - 1] == d); }
                    }
                }
            }
        }
    }

    /// Gives the turn to the first waiter of the next database, which then goes behind the others. Answers whom to wake.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_placed(),
        ensures
            final(self).is_sound(),
            final(self).waiting@ == old(self).waiting@, final(self).held == old(self).held,
            final(self).granted == out,
            final(self).next == old(self).next,
            out is None <==> old(self).waiting@.len() == 0,
            out is None ==> final(self).owed == 0 && final(self).turns@ == old(self).turns@,
            out matches Some(id) ==> final(self).owed == old(self).owed && final(self).turns@ == turned(old(self).turns@)
                && exists|at: int| #[trigger] is_first(old(self).waiting@, old(self).turns@[0], at) && old(self).waiting@[at].id == id,
    ))]
    fn give_turn(&mut self) -> Option<u64> {
        self.granted = None;
        if self.turns.len() == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { if self.waiting@.len() > 0 { assert(self.turns@.contains(self.waiting@[0].database)); } }
            self.owed = 0;
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost order = self.turns@; }
        let database = self.turns[0];
        #[cfg(verus_keep_ghost)]
        proof! { assert(waits(self.waiting@, order[0])); }
        let Some(at) = self.first_of(database) else { return None };
        self.turns.remove(0);
        self.turns.push(database);
        self.granted = Some(self.waiting[at].id);
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = self.turns@;
            assert(now == turned(order));
            assert(forall|i: int| 0 <= i < order.len() - 1 ==> #[trigger] now[i] == order[i + 1]);
            assert(now[order.len() - 1] == order[0]);
            assert forall|d: u128| order.contains(d) implies now.contains(d) by {
                let k = choose|k: int| 0 <= k < order.len() && order[k] == d;
                if k == 0 { assert(now[order.len() - 1] == d); } else { assert(now[k - 1] == d); }
            }
            assert(has(self.waiting@, self.waiting@[at as int].id));
            assert(is_first(self.waiting@, order[0], at as int));
        }
        self.granted
    }

    /// The waiter `id` leaves without a slot. Answers whom to wake: its turn, if it had it, goes to the next one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_sound(),
        ensures
            final(self).is_sound(),
            final(self).held == old(self).held,
            final(self).next == old(self).next,
            final(self).owed == if final(self).granted is Some { old(self).owed } else { 0 },
            old(self).granted != Some(id) ==> out is None && final(self).granted == old(self).granted,
            old(self).granted == Some(id) ==> out == final(self).granted && (out is None <==> final(self).waiting@.len() == 0),
            !has(old(self).waiting@, id) ==> final(self).waiting@ == old(self).waiting@,
            has(old(self).waiting@, id) ==> exists|at: int| 0 <= at < old(self).waiting@.len()
                && (#[trigger] old(self).waiting@[at]).id == id && final(self).waiting@ == old(self).waiting@.remove(at),
    ))]
    pub(super) fn leave(&mut self, id: u64) -> Option<u64> {
        let Some(at) = self.place_of(id) else { return None };
        self.take_out(at);
        if self.is_anothers_turn(Some(id)) || self.granted.is_none() { return None; }
        self.give_turn()
    }

    /// A request is admitted and holds a slot. `mine` is its place in the queue, if it waited. Answers whom to wake: with the
    /// turn used, the next one that is owed begins.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_sound(), old(self).held < usize::MAX,
        ensures
            final(self).is_sound(),
            final(self).held == old(self).held + 1,
            final(self).next == old(self).next,
            mine matches Some(id) ==> (
                if has(old(self).waiting@, id) {
                    exists|at: int| 0 <= at < old(self).waiting@.len()
                        && (#[trigger] old(self).waiting@[at]).id == id && final(self).waiting@ == old(self).waiting@.remove(at)
                } else { final(self).waiting@ == old(self).waiting@ }
            ),
            old(self).granted is None || old(self).granted != mine ==> out is None && final(self).granted == old(self).granted,
            old(self).granted is Some && old(self).granted == mine ==> out == final(self).granted
                && (out is Some <==> old(self).owed > 0 && final(self).waiting@.len() > 0),
            out is Some ==> final(self).owed + 1 == old(self).owed,
            old(self).granted != mine ==> final(self).owed == old(self).owed,
            mine is None ==> final(self).waiting@ == old(self).waiting@ && final(self).turns@ == old(self).turns@,
    ))]
    pub(super) fn admit(&mut self, mine: Option<u64>) -> Option<u64> {
        self.held += 1;
        let Some(id) = mine else { return None };
        let Some(at) = self.place_of(id) else { return None };
        self.take_out(at);
        if self.is_anothers_turn(mine) || self.granted.is_none() { return None; }
        self.next_owed()
    }

    /// The waiter `id` was asked and only a pace stops it, so another one can use the slot. It goes on waiting, without the turn.
    /// Answers whom to wake: the next turn that is owed begins, and with none owed everybody may ask.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_sound(),
        ensures
            final(self).is_sound(),
            final(self).waiting@ == old(self).waiting@, final(self).held == old(self).held,
            final(self).next == old(self).next,
            old(self).granted != Some(id) ==> final(self).owed == old(self).owed,
            old(self).granted == Some(id) && old(self).owed > 0 ==> final(self).owed + 1 == old(self).owed,
            old(self).granted != Some(id) ==> out is None && final(self).granted == old(self).granted,
            old(self).granted == Some(id) ==> out == final(self).granted && (out is Some <==> old(self).owed > 0),
            old(self).owed > 0 && old(self).granted == Some(id) ==> final(self).owed < old(self).owed,
    ))]
    pub(super) fn pass(&mut self, id: u64) -> Option<u64> {
        if self.is_anothers_turn(Some(id)) || self.granted.is_none() { return None; }
        self.next_owed()
    }

    /// The turn that stands is over, and the next one that is owed begins.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_placed(),
        ensures
            final(self).is_sound(),
            final(self).waiting@ == old(self).waiting@, final(self).held == old(self).held,
            out == final(self).granted,
            final(self).next == old(self).next,
            out is Some ==> final(self).owed + 1 == old(self).owed,
            out is Some <==> old(self).owed > 0 && old(self).waiting@.len() > 0,
            old(self).owed > 0 ==> final(self).owed < old(self).owed,
            out is None ==> final(self).turns@ == old(self).turns@,
    ))]
    fn next_owed(&mut self) -> Option<u64> {
        if self.owed == 0 {
            self.granted = None;
            return None;
        }
        self.owed -= 1;
        self.give_turn()
    }

    /// An activation ends, and its slot comes free. Answers whom to wake. A turn that somebody has is not taken from them: the
    /// one for this slot follows it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_sound(),
        ensures
            final(self).is_sound(),
            final(self).waiting@ == old(self).waiting@,
            final(self).held == if old(self).held == 0 { 0 } else { old(self).held - 1 },
            final(self).next == old(self).next,
            old(self).owed == usize::MAX ==> final(self).owed == usize::MAX,
            old(self).granted is Some ==> out is None && final(self).granted == old(self).granted && final(self).turns@ == old(self).turns@
                && (old(self).owed < usize::MAX ==> final(self).owed == old(self).owed + 1),
            old(self).granted is None ==> out == final(self).granted && (out is None <==> old(self).waiting@.len() == 0),
            out is Some ==> final(self).turns@ == turned(old(self).turns@),
    ))]
    pub(super) fn end(&mut self) -> Option<u64> {
        if self.held > 0 { self.held -= 1; }
        if self.granted.is_none() { return self.give_turn(); }
        if self.owed < usize::MAX { self.owed += 1; }
        None
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn databases_take_turns_and_two_slots_that_come_free_together_give_two_turns() {
        let mut queue = Queue::empty();
        for _ in 0..2 { assert_eq!(queue.admit(None), None); }
        let [a1, a2, b1] = [7, 7, 8].map(|database| queue.join(database).unwrap());
        assert_eq!(queue.end(), Some(a1));
        assert_eq!(queue.end(), None, "the first turn is not taken away");
        assert!(queue.is_anothers_turn(Some(b1)) && queue.is_anothers_turn(None) && !queue.is_anothers_turn(Some(a1)));
        assert_eq!(queue.admit(Some(a1)), Some(b1), "the other database comes before the second waiter of the first");
        assert_eq!(queue.admit(Some(b1)), None);
        assert_eq!((queue.held, queue.waiting.len()), (2, 1));
        assert_eq!(queue.end(), Some(a2));
    }

    /// (Unrun.)
    #[test]
    fn a_waiter_that_a_pace_stops_does_not_hold_up_the_others() {
        let mut queue = Queue::empty();
        for _ in 0..2 { assert_eq!(queue.admit(None), None); }
        let [a, b] = [7, 8].map(|database| queue.join(database).unwrap());
        assert_eq!((queue.end(), queue.end()), (Some(a), None));
        assert_eq!(queue.pass(b), None, "it has no turn to pass on");
        assert_eq!(queue.pass(a), Some(b), "the second free slot goes to the next one");
        assert_eq!(queue.pass(b), None);
        assert!(!queue.is_anothers_turn(None), "with no turn left everybody may ask");
        assert_eq!(queue.waiting.len(), 2);
    }

    /// (Unrun.)
    #[test]
    fn the_turn_of_one_that_leaves_goes_to_the_next() {
        let mut queue = Queue::empty();
        assert_eq!(queue.admit(None), None);
        let [a, b] = [7, 8].map(|database| queue.join(database).unwrap());
        assert_eq!(queue.end(), Some(a));
        assert_eq!(queue.leave(b), None, "it was not its turn");
        let b = queue.join(8).unwrap();
        assert_eq!(queue.leave(a), Some(b));
        assert_eq!(queue.leave(b), None);
        assert_eq!((queue.granted, queue.turns.len()), (None, 0));
    }
}
