//! Placement on the speculative transaction line.

#![allow(unexpected_cfgs)]

use super::TxKey;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_storage_encoding::coord::{TimedCut, Version};
use rtdb_storage_encoding::position::TransactionKey;
use std::collections::{BTreeSet, VecDeque};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// Both fresh decisions and rebound decisions must use the issued position, and follow the last decision of the log:
/// a replay refuses a record that goes back in position or in system time, so it must never be sealed.
/// Rebinding can supply an already materialized conflict footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if cut.after(previous) && cut.basis.version == issued && (footprint.is_none() || footprint == Some(issued.0)) {
        Some(issued.0)
    } else { None },
))]
pub(crate) fn candidate_position(
    previous: TimedCut, cut: TimedCut, issued: Version, footprint: Option<u64>,
) -> Option<u64> {
    if !cut.follows(previous) { return None; }
    let position = cut.basis.position();
    if position != issued.0 { return None; }
    if let Some(at) = footprint {
        if at != position { return None; }
    }
    Some(position)
}

/// The batch owns the rows staged from its record, so an entry has no rows of its own to disagree with it.
/// The timed cut is fixed for the lifetime of a staged decision. Rebinding
/// erasure metadata and applying a witness cannot change its order.
pub(super) struct Pending<B, M> {
    cut: TimedCut,
    pub(super) key: TxKey,
    pub(super) batch: B,
    pub(super) meta: M,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<B, M> Pending<B, M> {
        pub(super) closed spec fn cut_value(&self) -> TimedCut { self.cut }
        pub(super) closed spec fn parts(&self) -> (TxKey, B, M) {
            (self.key, self.batch, self.meta)
        }
    }

    pub(super) open spec fn ordered<B, M>(q: Seq<Pending<B, M>>) -> bool {
        forall|i: int, j: int| 0 <= i < j < q.len() ==>
            (#[trigger] q[i]).cut_value().basis.version.0 < (#[trigger] q[j]).cut_value().basis.version.0
    }

    pub(super) open spec fn exact<B, M>(q: Seq<Pending<B, M>>, n: int, through: Version) -> bool {
        &&& 0 < n <= q.len()
        &&& q[n - 1].cut_value().basis.version == through
        &&& forall|i: int| 0 <= i < q.len() ==>
            ((i < n) == ((#[trigger] q[i]).cut_value().basis.version.0 <= through.0))
    }

    pub(super) open spec fn withdrawn<B, M>(
        before: Seq<Pending<B, M>>, kept: nat, keys: Seq<TxKey>, position: u64,
    ) -> bool {
        forall|i: int| 0 <= i < keys.len() ==> {
            &&& #[trigger] keys[i] == before[kept + i].parts().0
            &&& before[kept + i].cut_value().basis.version.0 >= position
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<B, M> Pending<B, M> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.cut_value() == cut, out.parts() == (key, batch, meta),
    ))]
    pub(super) fn new(cut: TimedCut, key: TxKey, batch: B, meta: M) -> Self {
        Self { cut, key, batch, meta }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut_value()))]
    pub(super) fn cut(&self) -> TimedCut { self.cut }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        *out.0 == self.parts().1, *out.1 == self.parts().2,
    ))]
    pub(super) fn contents(&self) -> (&B, &M) {
        (&self.batch, &self.meta)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut_value().basis.version.0))]
    pub(super) fn position(&self) -> u64 { self.cut.basis.position() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.parts().0.owns(self.cut_value(), write, *receipt, namespace),
    ))]
    pub(super) fn owns<R, G>(&self, write: TransactionKey, receipt: &Receipt<R, G>, namespace: Option<[u8; 32]>) -> bool {
        self.key.matches_staged(self.cut, write, receipt, namespace)
    }
}

/// The deque owns each staged decision. The tree is only its retry lookup
/// index. Structural edits below update both before exposing the new queue.
pub(super) struct Queue<B, M> {
    entries: VecDeque<Pending<B, M>>,
    slots: BTreeSet<TxKey>,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) type Slot = (Option<[u8; 32]>, Seq<u8>);

    pub(super) open spec fn names<B, M>(q: Seq<Pending<B, M>>) -> Seq<Slot> {
        q.map_values(|p: Pending<B, M>| p.parts().0.deep_view())
    }

    impl<B, M> View for Queue<B, M> {
        type V = Seq<Pending<B, M>>;
        closed spec fn view(&self) -> Self::V { self.entries@ }
    }

    impl<B, M> Queue<B, M> {
        pub(super) closed spec fn represented(&self) -> bool {
            btree_set_inv(&self.slots) && self.slots.deep_view() == names(self@).to_set()
        }

        pub(super) open spec fn indexed(&self) -> bool {
            self.represented() && names(self@).no_duplicates()
        }

        /// The cut of the last pending decision, or the durable head's.
        pub(super) open spec fn last_cut(&self, durable: TimedCut) -> TimedCut {
            if self@.len() == 0 { durable } else { self@.last().cut_value() }
        }
    }

    proof fn remove_name(xs: Seq<Slot>, i: int)
        requires 0 <= i < xs.len(), xs.no_duplicates(),
        ensures
            xs.remove(i).no_duplicates(),
            xs.remove(i).to_set() == xs.to_set().remove(xs[i]),
    {
        let ys = xs.remove(i);
        assert forall|j: int, k: int| 0 <= j < ys.len() && 0 <= k < ys.len() && j != k
            implies ys[j] != ys[k] by {
            assert(ys[j] == xs[if j < i { j } else { j + 1 }]);
            assert(ys[k] == xs[if k < i { k } else { k + 1 }]);
        }
        assert forall|name: Slot| ys.to_set().contains(name)
            == xs.to_set().remove(xs[i]).contains(name) by {
            if ys.contains(name) {
                let j = choose|j: int| 0 <= j < ys.len() && ys[j] == name;
                assert(name == xs[if j < i { j } else { j + 1 }]);
            } else if xs.contains(name) && name != xs[i] {
                let j = choose|j: int| 0 <= j < xs.len() && xs[j] == name;
                assert(name == ys[if j < i { j } else { j - 1 }]);
            }
        }
        assert(ys.to_set() =~= xs.to_set().remove(xs[i]));
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<B, M> Queue<B, M> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == Seq::<Pending<B, M>>::empty(), out.indexed(),
    ))]
    pub(super) fn new() -> Self {
        let empty = Self { entries: VecDeque::new(), slots: BTreeSet::new() };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(empty.slots.deep_view() =~= Set::<Slot>::empty());
            assert(names(empty@).to_set() =~= Set::<Slot>::empty());
        }
        empty
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub(super) fn entries(&self) -> &VecDeque<Pending<B, M>> {
        &self.entries
    }

    /// The cut that the next decision follows, over a durable head at `durable`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.last_cut(durable)))]
    pub(super) fn last_decided(&self, durable: TimedCut) -> TimedCut {
        let pending = self.entries.len();
        if pending == 0 { durable } else { self.entries[pending - 1].cut() }
    }

    /// The position of a candidate that follows the last decision ([`candidate_position`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if cut.after(self.last_cut(durable)) && cut.basis.version == issued
            && (footprint.is_none() || footprint == Some(issued.0))
        { Some(issued.0) } else { None },
    ))]
    pub(super) fn next_position(
        &self, durable: TimedCut, cut: TimedCut, issued: Version, footprint: Option<u64>,
    ) -> Option<u64> {
        candidate_position(self.last_decided(durable), cut, issued, footprint)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.indexed(),
        ensures
            out == names(self@).contains(key.deep_view()),
            out == (exists|i: int| 0 <= i < self@.len() && {
                let owner = (#[trigger] self@[i]).parts().0;
                owner.namespace == key.namespace && owner.key.wire() == key.key.wire()
            }),
    ))]
    pub(super) fn is_deciding(&self, key: &TxKey) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { TxKey::ordered_slots(); }
        let present = self.slots.contains(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_btree_set_contains_ensures_if_obeys_cmp_deep_eq(&self.slots, key, present);
            if present {
                let i = choose|i: int| 0 <= i < names(self@).len() && names(self@)[i] == key.deep_view();
                assert(self@[i].parts().0.deep_view() == key.deep_view());
            } else {
                assert forall|i: int| 0 <= i < self@.len() implies
                    (#[trigger] self@[i]).parts().0.deep_view() != key.deep_view() by {
                    assert(names(self@)[i] != key.deep_view());
                }
            }
        }
        present
    }

    /// The batch and metadata may change at a pending position. Neither
    /// the retry slot nor the cut can be borrowed mutably by a caller.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires i < old(self)@.len(),
        ensures
            final(self)@.len() == old(self)@.len(),
            old(self).indexed() ==> final(self).indexed(),
            ordered(old(self)@) ==> ordered(final(self)@),
            names(final(self)@) == names(old(self)@),
            *out.0 == old(self)@[i as int].parts().1 && *out.1 == old(self)@[i as int].parts().2,
            final(self)@[i as int].parts() == (
                old(self)@[i as int].parts().0, *final(out.0), *final(out.1),
            ),
            forall|j: int| 0 <= j < old(self)@.len() && i != j ==>
                #[trigger] final(self)@[j] == old(self)@[j],
            forall|j: int| 0 <= j < old(self)@.len() ==>
                (#[trigger] final(self)@[j]).cut_value() == old(self)@[j].cut_value(),
    ))]
    pub(super) fn edit(&mut self, i: usize) -> (&mut B, &mut M) {
        #[cfg(verus_keep_ghost)]
        proof! {
            let q = self@;
            assert forall|p: Pending<B, M>|
                p.key == q[i as int].key && p.cut == q[i as int].cut
                implies names(#[trigger] q.update(i as int, p)) == names(q) by {
                assert(names(q.update(i as int, p)) =~= names(q));
            }
        }
        let p = &mut self.entries[i];
        (&mut p.batch, &mut p.meta)
    }
}

/// The duplicate verdict takes precedence even for a non-advancing version.
pub(super) enum Refused {
    Occupied,
    Regressed,
}

/// Publish a staged decision only after checking the actual queue tail
/// and its pending slots. On refusal neither structure changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(q).indexed(),
    ensures
        final(q).indexed(),
        (out == Err(Refused::Occupied)) == names(old(q)@).contains(decision.parts().0.deep_view()),
        out.is_ok() == (!names(old(q)@).contains(decision.parts().0.deep_view())
            && (old(q)@.len() == 0
                || old(q)@.last().cut_value().basis.version.0 < decision.cut_value().basis.version.0)),
        out matches Ok(value) ==> *value == decision && final(q)@ == old(q)@.push(decision),
        out.is_err() ==> *final(q) == *old(q),
        ordered(old(q)@) ==> ordered(final(q)@),
))]
pub(super) fn stage<B, M>(
    q: &mut Queue<B, M>, decision: Pending<B, M>,
) -> Result<&Pending<B, M>, Refused> {
    if q.is_deciding(&decision.key) { return Err(Refused::Occupied); }
    let n = q.entries.len();
    if n != 0 && q.entries[n - 1].position() >= decision.position() { return Err(Refused::Regressed); }
    let slot = decision.key.clone();
    #[cfg(verus_keep_ghost)]
    proof! { TxKey::ordered_slots(); }
    let _fresh = q.slots.insert(slot);
    q.entries.push_back(decision);
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&old(q).slots, &q.slots, slot, _fresh);
        assert(names(q@) =~= names(old(q)@) + seq![slot.deep_view()]);
        Seq::lemma_to_set_insert_commutes(names(old(q)@), slot.deep_view());
        assert forall|i: int, j: int| 0 <= i < q@.len() && 0 <= j < q@.len() && i != j
            implies names(q@)[i] != names(q@)[j] by {
            if i < n { assert(names(q@)[i] == names(old(q)@)[i]); }
            if j < n { assert(names(q@)[j] == names(old(q)@)[j]); }
        }
        if ordered(old(q)@) {
            assert forall|i: int, j: int| 0 <= i < j < q@.len() implies
                (#[trigger] q@[i]).cut_value().basis.version.0 < (#[trigger] q@[j]).cut_value().basis.version.0 by {
                if j == n {
                    assert(q@[i] == old(q)@[i]);
                    assert(q@[i].cut_value().basis.version.0 <= old(q)@[n - 1].cut_value().basis.version.0);
                } else {
                    assert(q@[i] == old(q)@[i] && q@[j] == old(q)@[j]);
                }
            }
        }
    }
    Ok(&q.entries[n])
}

/// The number of caller writes or applied receipts already names the boundary.
/// A single lookup suffices even with gaps between the pending versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 0 < count <= q@.len() && q@[count - 1].cut_value().basis.version == through {
        Some(q@[count - 1].cut_value())
    } else { None },
    ordered(q@) ==> (out.is_some() == exact(q@, count as int, through)),
))]
pub(super) fn prefix<B, M>(
    q: &Queue<B, M>, count: usize, through: Version,
) -> Option<TimedCut> {
    if count == 0 || count > q.entries.len() { return None; }
    let cut = q.entries[count - 1].cut();
    if cut.basis.position() != through.0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ordered(q@) {
            assert forall|i: int| 0 <= i < q@.len() implies
                ((i < count) == ((#[trigger] q@[i]).cut_value().basis.version.0 <= through.0)) by {}
        }
    }
    Some(cut)
}

#[cfg(verus_keep_ghost)]
verus! {
    proof fn subrange_order<B, M>(q: Seq<Pending<B, M>>, lo: int, hi: int)
        requires ordered(q), 0 <= lo <= hi <= q.len(),
        ensures ordered(q.subrange(lo, hi)),
    {
        let span = q.subrange(lo, hi);
        assert forall|i: int, j: int| 0 <= i < j < span.len() implies
            (#[trigger] span[i]).cut_value().basis.version.0 < (#[trigger] span[j]).cut_value().basis.version.0 by {
            assert(span[i] == q[lo + i] && span[j] == q[lo + j]);
        }
    }
}

pub(super) enum End { First, Last }

/// Acknowledgement removes the oldest decision and withdrawal the newest.
/// Both discharge precisely the removed key and leave every other key pending.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (old(q)@.len() != 0),
    out matches Some(item) ==> match end {
        End::First => item == old(q)@[0] && final(q)@ == old(q)@.skip(1),
        End::Last => item == old(q)@.last() && final(q)@ == old(q)@.drop_last(),
    },
    out.is_none() ==> final(q)@ == old(q)@,
    ordered(old(q)@) ==> ordered(final(q)@),
    old(q).indexed() ==> final(q).indexed(),
))]
pub(super) fn pop<B, M>(q: &mut Queue<B, M>, end: End) -> Option<Pending<B, M>> {
    let entry = match end {
        End::First => q.entries.pop_front()?,
        End::Last => q.entries.pop_back()?,
    };
    #[cfg(verus_keep_ghost)]
    proof! { TxKey::ordered_slots(); }
    let _found = q.slots.remove(&entry.key);
    #[cfg(verus_keep_ghost)]
    proof! {
        let n = old(q)@.len() as int;
        let i = if end is First { 0 } else { n - 1 };
        if old(q).indexed() {
            lemma_btree_set_remove_ensures_if_obeys_cmp_deep_eq(&old(q).slots, &q.slots, &entry.key, _found);
            let prior = names(old(q)@);
            assert(prior[i] == entry.key.deep_view());
            remove_name(prior, i);
            assert(names(q@) =~= prior.remove(i));
            assert(_found);
        }
        if ordered(old(q)@) {
            if end is First { subrange_order(old(q)@, 1, n); }
            else { subrange_order(old(q)@, 0, n - 1); }
        }
    }
    Some(entry)
}

/// Move the acknowledged prefix out, retaining the actual writes for deferred
/// release. The endpoint check establishes the requested count is available.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= old(q)@.len(),
    ensures
        old(q).indexed() ==> final(q).indexed(),
        out@ == old(q)@.take(count as int),
        final(q)@ == old(q)@.skip(count as int),
        ordered(old(q)@) ==> ordered(final(q)@) && ordered(out@),
))]
pub(super) fn retire<B, M>(
    q: &mut Queue<B, M>, count: usize,
) -> Vec<Pending<B, M>> {
    let mut retired = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            old(q).indexed() ==> q.indexed(),
            retired@.len() <= count <= old(q)@.len(),
            retired@ == old(q)@.take(retired@.len() as int),
            q@ == old(q)@.skip(retired@.len() as int),
        decreases count - retired.len(),
    ))]
    while retired.len() < count {
        retired.push(pop(q, End::First).unwrap());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(retired@ =~= old(q)@.take(retired@.len() as int));
            assert(q@ =~= old(q)@.skip(retired@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ordered(old(q)@) {
            subrange_order(old(q)@, 0, count as int);
            subrange_order(old(q)@, count as int, old(q)@.len() as int);
        }
    }
    retired
}

/// Withdraw the entire suffix at or above the specified version. Return
/// precisely the removed transaction identities in their decision order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    old(q).indexed() ==> final(q).indexed(),
    final(q)@.len() + out@.len() == old(q)@.len(),
    final(q)@ == old(q)@.take(final(q)@.len() as int),
    withdrawn(old(q)@, final(q)@.len(), out@, position),
    ordered(old(q)@) ==> ordered(final(q)@) && forall|i: int| 0 <= i < final(q)@.len() ==>
        (#[trigger] final(q)@[i]).cut_value().basis.version.0 < position,
))]
pub(super) fn withdraw_from<B, M>(
    q: &mut Queue<B, M>, position: u64,
) -> Vec<TxKey> {
    let mut dropped = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            old(q).indexed() ==> q.indexed(),
            q@.len() + dropped@.len() == old(q)@.len(),
            q@ == old(q)@.take(q@.len() as int),
            forall|i: int| 0 <= i < dropped@.len() ==> {
                &&& #[trigger] dropped@[i] == old(q)@[old(q)@.len() - 1 - i].parts().0
                &&& old(q)@[old(q)@.len() - 1 - i].cut_value().basis.version.0 >= position
            },
        decreases q@.len(),
    ))]
    while q.entries.len() > 0 && q.entries[q.entries.len() - 1].position() >= position {
        let entry = pop(q, End::Last).unwrap();
        dropped.push(entry.key);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(q@ =~= old(q)@.take(q@.len() as int));
            assert(entry == old(q)@[q@.len() as int]);
            assert(entry.parts().0 == entry.key);
            assert(entry.cut_value().basis.version.0 >= position);
            assert(old(q)@.len() - 1 - (dropped@.len() - 1) == q@.len());
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ordered(old(q)@) {
            subrange_order(old(q)@, 0, q@.len() as int);
            assert forall|i: int| 0 <= i < q@.len() implies
                (#[trigger] q@[i]).cut_value().basis.version.0 < position by {
                assert(q@[i].cut_value().basis.version.0 <= q@[q@.len() - 1].cut_value().basis.version.0);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost tail = dropped@; }
    dropped.reverse();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < dropped@.len() implies {
            &&& #[trigger] dropped@[i] == old(q)@[q@.len() + i].parts().0
            &&& old(q)@[q@.len() + i].cut_value().basis.version.0 >= position
        } by {
            assert(dropped@[i] == tail[tail.len() - 1 - i]);
        }
        assert(withdrawn(old(q)@, q@.len(), dropped@, position));
    }
    dropped
}

#[test]
fn materialized_footprints_must_move_with_the_issued_version() {
    let at = |database, version, time| TimedCut {
        basis: rtdb_storage_encoding::coord::Cut::new([database; 16], version), system_time: rtdb_value::timestamp::Timestamp(time),
    };
    let (previous, cut) = (at(9, 3, 1), at(9, 5, 1));
    assert_eq!(candidate_position(previous, cut, Version(5), None), Some(5));
    assert_eq!(candidate_position(previous, cut, Version(5), Some(5)), Some(5));
    assert_eq!(candidate_position(previous, cut, Version(5), Some(4)), None);
    assert_eq!(candidate_position(previous, cut, Version(4), Some(4)), None);
    assert_eq!(candidate_position(at(9, 3, 2), cut, Version(5), None), None, "system time does not go back");
    assert_eq!(candidate_position(at(9, 0, 2), cut, Version(5), None), Some(5), "a log without a decision has no time");
    assert_eq!(candidate_position(at(9, 5, 1), cut, Version(5), None), None);
    assert_eq!(candidate_position(at(8, 3, 1), cut, Version(5), None), None, "the last decision is of this log");
}

#[test]
fn the_prefix_endpoint_is_exact_across_gaps_and_mixed_retirements() {
    let at = |v| TimedCut {
        basis: rtdb_storage_encoding::coord::Cut::new([2; 16], v),
        system_time: rtdb_value::timestamp::Timestamp(17),
    };
    let key = |n: u8| TxKey {
        namespace: None,
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual([n; 16]).unwrap(),
    };
    let offer = |v, n| Pending::new(at(v), key(n), n, ());
    let mut q = Queue::new();
    assert_eq!(q.last_decided(at(1)), at(1));
    assert!(prefix(&q, 0, Version(0)).is_none());
    for (v, n) in [(2, 1), (5, 2), (6, 3), (10, 4)] {
        assert!(stage(&mut q, offer(v, n)).is_ok());
        assert!(q.is_deciding(&key(n)));
    }
    assert_eq!(q.last_decided(at(1)), at(10));
    assert_eq!(q.next_position(at(1), at(9), Version(9), None), None);
    assert_eq!(q.next_position(at(1), at(11), Version(11), None), Some(11));
    assert!(matches!(stage(&mut q, offer(10, 5)), Err(Refused::Regressed)));
    assert!(matches!(stage(&mut q, offer(9, 6)), Err(Refused::Regressed)));
    assert!(matches!(stage(&mut q, offer(10, 1)), Err(Refused::Occupied)));
    assert!(matches!(stage(&mut q, offer(11, 4)), Err(Refused::Occupied)));
    assert_eq!(q.entries().len(), 4);
    assert!(!q.is_deciding(&key(5)));
    *q.edit(2).0 = 7;
    assert!(q.is_deciding(&key(3)));
    assert!(!q.is_deciding(&key(7)));
    assert_eq!(prefix(&q, 2, Version(5)), Some(at(5)));
    for (count, through) in [(2, 4), (3, 5), (1, 3), (0, 0), (usize::MAX, 10)] {
        assert!(prefix(&q, count, Version(through)).is_none());
    }
    assert_eq!(pop(&mut q, End::First).unwrap().key, key(1));
    assert!(!q.is_deciding(&key(1)));
    let n = 1;
    assert_eq!(prefix(&q, n, Version(5)), Some(at(5)));
    assert_eq!(retire(&mut q, n)[0].key, key(2));
    assert!(!q.is_deciding(&key(2)));
    assert_eq!(withdraw_from(&mut q, 6), [key(3), key(4)]);
    assert!(q.entries().is_empty());
    assert!(!q.is_deciding(&key(3)) && !q.is_deciding(&key(4)));
    assert!(stage(&mut q, offer(6, 3)).is_ok());
    assert!(withdraw_from(&mut q, 7).is_empty());
    assert_eq!(withdraw_from(&mut q, 0), [key(3)]);
}
