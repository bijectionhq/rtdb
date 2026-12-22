//! Placement on the speculative transaction line.

#![allow(unexpected_cfgs)]

use super::TxKey;
use rtdb_tx::transact::Receipt;
use rtdb_value::coord::{TimedCut, Version};
use rtdb_value::position::TransactionKey;
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Both fresh decisions and rebound decisions must use the issued position.
/// Rebinding can supply an already materialized conflict footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if cut.basis.version == issued && (footprint.is_none() || footprint == Some(issued.0)) {
        Some(issued.0)
    } else { None },
))]
pub(crate) fn candidate_position(cut: TimedCut, issued: Version, footprint: Option<u64>) -> Option<u64> {
    let position = cut.basis.position();
    if position != issued.0 { return None; }
    if let Some(at) = footprint {
        if at != position { return None; }
    }
    Some(position)
}

/// The timed cut is fixed for the lifetime of a staged decision. Rebinding
/// erasure metadata and applying a witness cannot change its order.
pub(super) struct Pending<B, W, M> {
    cut: TimedCut,
    pub(super) key: TxKey,
    pub(super) batch: B,
    pub(super) write: W,
    pub(super) meta: M,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<B, W, M> Pending<B, W, M> {
        pub(super) closed spec fn cut_value(&self) -> TimedCut { self.cut }
        pub(super) closed spec fn parts(&self) -> (TxKey, B, W, M) {
            (self.key, self.batch, self.write, self.meta)
        }
    }

    pub(super) open spec fn ordered<B, W, M>(q: Seq<Pending<B, W, M>>) -> bool {
        forall|i: int, j: int| 0 <= i < j < q.len() ==>
            (#[trigger] q[i]).cut_value().basis.version.0 < (#[trigger] q[j]).cut_value().basis.version.0
    }

    pub(super) open spec fn exact<B, W, M>(q: Seq<Pending<B, W, M>>, n: int, through: Version) -> bool {
        &&& 0 < n <= q.len()
        &&& q[n - 1].cut_value().basis.version == through
        &&& forall|i: int| 0 <= i < q.len() ==>
            ((i < n) == ((#[trigger] q[i]).cut_value().basis.version.0 <= through.0))
    }

    pub(super) open spec fn withdrawn<B, W, M>(
        before: Seq<Pending<B, W, M>>, kept: nat, keys: Seq<TxKey>, position: u64,
    ) -> bool {
        forall|i: int| 0 <= i < keys.len() ==> {
            &&& #[trigger] keys[i] == before[kept + i].parts().0
            &&& before[kept + i].cut_value().basis.version.0 >= position
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<B, W, M> Pending<B, W, M> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.cut_value() == cut, out.parts() == (key, batch, write, meta),
    ))]
    pub(super) fn new(cut: TimedCut, key: TxKey, batch: B, write: W, meta: M) -> Self {
        Self { cut, key, batch, write, meta }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut_value()))]
    pub(super) fn cut(&self) -> TimedCut { self.cut }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut_value().basis.version.0))]
    pub(super) fn position(&self) -> u64 { self.cut.basis.position() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.parts().0.owns(self.cut_value(), write, *receipt, namespace),
    ))]
    pub(super) fn owns(&self, write: TransactionKey, receipt: &Receipt, namespace: Option<[u8; 32]>) -> bool {
        self.key.matches_staged(self.cut, write, receipt, namespace)
    }
}

/// Publish a staged decision only after checking the actual queue tail.
/// On refusal the entire pending suffix stays in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (old(q)@.len() == 0
        || old(q)@.last().cut_value().basis.version.0 < decision.cut_value().basis.version.0),
    out matches Some(value) ==> *value == decision && final(q)@ == old(q)@.push(decision),
    out.is_none() ==> final(q)@ == old(q)@,
    ordered(old(q)@) ==> ordered(final(q)@),
))]
pub(super) fn stage<B, W, M>(
    q: &mut VecDeque<Pending<B, W, M>>, decision: Pending<B, W, M>,
) -> Option<&Pending<B, W, M>> {
    let n = q.len();
    if n != 0 && q[n - 1].position() >= decision.position() { return None; }
    q.push_back(decision);
    #[cfg(verus_keep_ghost)]
    proof! {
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
    Some(&q[n])
}

/// The number of caller writes or applied receipts already names the boundary.
/// A single lookup suffices even with gaps between the pending versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 0 < count <= q@.len() && q@[count - 1].cut_value().basis.version == through {
        Some(q@[count - 1].cut_value())
    } else { None },
    ordered(q@) ==> (out.is_some() == exact(q@, count as int, through)),
))]
pub(super) fn prefix<B, W, M>(
    q: &VecDeque<Pending<B, W, M>>, count: usize, through: Version,
) -> Option<TimedCut> {
    if count == 0 || count > q.len() { return None; }
    let cut = q[count - 1].cut();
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
    proof fn subrange_order<B, W, M>(q: Seq<Pending<B, W, M>>, lo: int, hi: int)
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

/// Both individual adoption and group retirement leave an ordered suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (old(q)@.len() != 0),
    out matches Some(item) ==> item == old(q)@[0] && final(q)@ == old(q)@.skip(1),
    out.is_none() ==> final(q)@ == old(q)@,
    ordered(old(q)@) ==> ordered(final(q)@),
))]
pub(super) fn retire_first<B, W, M>(q: &mut VecDeque<Pending<B, W, M>>) -> Option<Pending<B, W, M>> {
    let first = q.pop_front();
    #[cfg(verus_keep_ghost)]
    proof! {
        if ordered(old(q)@) && old(q)@.len() > 0 {
            subrange_order(old(q)@, 1, old(q)@.len() as int);
        }
    }
    first
}

/// Move the acknowledged prefix out, retaining the actual writes for deferred
/// release. The endpoint check establishes the requested count is available.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= old(q)@.len(),
    ensures
        out@ == old(q)@.take(count as int),
        final(q)@ == old(q)@.skip(count as int),
        ordered(old(q)@) ==> ordered(final(q)@) && ordered(out@),
))]
pub(super) fn retire<B, W, M>(
    q: &mut VecDeque<Pending<B, W, M>>, count: usize,
) -> Vec<Pending<B, W, M>> {
    let mut retired = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            retired@.len() <= count <= old(q)@.len(),
            retired@ == old(q)@.take(retired@.len() as int),
            q@ == old(q)@.skip(retired@.len() as int),
        decreases count - retired.len(),
    ))]
    while retired.len() < count {
        retired.push(retire_first(q).unwrap());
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
    final(q)@.len() + out@.len() == old(q)@.len(),
    final(q)@ == old(q)@.take(final(q)@.len() as int),
    withdrawn(old(q)@, final(q)@.len(), out@, position),
    ordered(old(q)@) ==> ordered(final(q)@) && forall|i: int| 0 <= i < final(q)@.len() ==>
        (#[trigger] final(q)@[i]).cut_value().basis.version.0 < position,
))]
pub(super) fn withdraw_from<B, W, M>(
    q: &mut VecDeque<Pending<B, W, M>>, position: u64,
) -> Vec<TxKey> {
    let mut dropped = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            q@.len() + dropped@.len() == old(q)@.len(),
            q@ == old(q)@.take(q@.len() as int),
            forall|i: int| 0 <= i < dropped@.len() ==> {
                &&& #[trigger] dropped@[i] == old(q)@[old(q)@.len() - 1 - i].parts().0
                &&& old(q)@[old(q)@.len() - 1 - i].cut_value().basis.version.0 >= position
            },
        decreases q.len(),
    ))]
    while q.len() > 0 && q[q.len() - 1].position() >= position {
        let entry = q.pop_back().unwrap();
        dropped.push(entry.key);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(q@ =~= old(q)@.take(q@.len() as int));
            assert(entry == old(q)@[q@.len() as int]);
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
    let tail = verus_exec_expr! { Ghost(dropped@) };
    dropped.reverse();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < dropped@.len() implies {
            &&& #[trigger] dropped@[i] == old(q)@[q@.len() + i].parts().0
            &&& old(q)@[q@.len() + i].cut_value().basis.version.0 >= position
        } by {
            assert(dropped@[i] == tail@[tail@.len() - 1 - i]);
        }
        assert(withdrawn(old(q)@, q@.len(), dropped@, position));
    }
    dropped
}

#[test]
fn materialized_footprints_must_move_with_the_issued_version() {
    let cut = TimedCut { basis: rtdb_value::coord::Cut::new([9; 16], 5), system_time: rtdb_value::timestamp::Timestamp(1) };
    assert_eq!(candidate_position(cut, Version(5), None), Some(5));
    assert_eq!(candidate_position(cut, Version(5), Some(5)), Some(5));
    assert_eq!(candidate_position(cut, Version(5), Some(4)), None);
    assert_eq!(candidate_position(cut, Version(4), Some(4)), None);
}

#[test]
fn the_prefix_endpoint_is_exact_across_gaps_and_mixed_retirements() {
    let at = |v| TimedCut {
        basis: rtdb_value::coord::Cut::new([2; 16], v),
        system_time: rtdb_value::timestamp::Timestamp(17),
    };
    let key = |n: u8| TxKey {
        namespace: None,
        key: rtdb_value::retry_identity::RetryIdentity::perpetual([n; 16]).unwrap(),
    };
    let offer = |v, n| Pending::new(at(v), key(n), n, (), ());
    let mut q = VecDeque::new();
    assert!(prefix(&q, 0, Version(0)).is_none());
    for (v, n) in [(2, 1), (5, 2), (6, 3), (10, 4)] {
        assert!(stage(&mut q, offer(v, n)).is_some());
    }
    assert!(stage(&mut q, offer(10, 5)).is_none());
    assert!(stage(&mut q, offer(9, 6)).is_none());
    assert_eq!(q.len(), 4);
    assert_eq!(prefix(&q, 2, Version(5)), Some(at(5)));
    for (count, through) in [(2, 4), (3, 5), (1, 3), (0, 0), (usize::MAX, 10)] {
        assert!(prefix(&q, count, Version(through)).is_none());
    }
    assert_eq!(retire_first(&mut q).unwrap().key, key(1));
    let n = 1;
    assert_eq!(prefix(&q, n, Version(5)), Some(at(5)));
    assert_eq!(retire(&mut q, n)[0].key, key(2));
    assert_eq!(withdraw_from(&mut q, 6), [key(3), key(4)]);
    assert!(q.is_empty());
    assert!(stage(&mut q, offer(6, 3)).is_some());
    assert!(withdraw_from(&mut q, 7).is_empty());
    assert_eq!(withdraw_from(&mut q, 0), [key(3)]);
}
