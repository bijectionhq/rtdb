//! Take one ordered prefix from the writer queue. The first write can use
//! the whole turn even when its estimate exceeds the soft byte limit.

#![allow(unexpected_cfgs)]

use crate::acknowledged::admits_entry;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_storage_encoding::coord::WriterEpoch;
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Staged<Q, W> {
    pub(crate) work: Q,
    pub(crate) write: W,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// Physical position, writer epoch and estimated bytes.
    pub(crate) type Item = (Lsn, WriterEpoch, u64);

    pub(crate) open spec fn measured<Q, W, Stamp: Fn(&W) -> (Lsn, WriterEpoch), Cost: Fn(&Staged<Q, W>) -> u64>(
        staged: Seq<Staged<Q, W>>, stamp: Stamp, cost: Cost, items: Seq<Item>,
    ) -> bool {
        &&& staged.len() == items.len()
        &&& forall|i: int| 0 <= i < items.len() ==> #[trigger] call_requires(stamp, (&staged[i].write,))
        &&& forall|i: int, reply: (Lsn, WriterEpoch)| 0 <= i < items.len()
            && #[trigger] call_ensures(stamp, (&staged[i].write,), reply) ==> reply == (items[i].0, items[i].1)
        &&& forall|i: int| 0 <= i < items.len() ==> #[trigger] call_requires(cost, (&staged[i],))
        &&& forall|i: int, reply: u64| 0 <= i < items.len()
            && #[trigger] call_ensures(cost, (&staged[i],), reply) ==> reply == items[i].2
    }

    #[verifier::opaque]
    pub(crate) open spec fn bytes(items: Seq<Item>, n: int) -> int
        decreases n,
    {
        if 0 < n <= items.len() { bytes(items, n - 1) + items[n - 1].2 } else { 0 }
    }

    pub(crate) open spec fn fits(items: Seq<Item>, capacity: usize, limit: u64, n: int) -> bool {
        &&& 0 < n <= capacity
        &&& n <= items.len()
        &&& items[0].0.0 > 0
        &&& n == 1 || bytes(items, n) <= limit
        &&& forall|i: int| 0 <= i < n ==> {
            &&& (#[trigger] items[i]).0.0 == items[0].0.0 + i
            &&& items[i].1 == items[0].1
        }
    }

    proof fn shorter(items: Seq<Item>, k: int, n: int)
        requires 0 <= k <= n <= items.len(),
        ensures bytes(items, k) <= bytes(items, n),
        decreases n - k,
    {
        if k < n {
            shorter(items, k, n - 1);
            assert(bytes(items, n) == bytes(items, n - 1) + items[n - 1].2) by { reveal(bytes); }
        }
    }

    proof fn maximal(items: Seq<Item>, capacity: usize, limit: u64, n: int)
        requires 0 <= n, !fits(items, capacity, limit, n + 1),
        ensures forall|k: int| #[trigger] fits(items, capacity, limit, k) ==> k <= n,
    {
        assert forall|k: int| #[trigger] fits(items, capacity, limit, k) implies k <= n by {
            if k > n {
                shorter(items, n + 1, k);
                assert(fits(items, capacity, limit, n + 1));
            }
        }
    }
}

/// Keep each waiter and write in the same slot. A malformed zero position
/// leaves the queue untouched for the caller's ordinary stop path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: int| 0 <= i < old(staged)@.len() ==> #[trigger] call_requires(stamp, (&old(staged)@[i].write,)),
        forall|i: int| 0 <= i < old(staged)@.len() ==> #[trigger] call_requires(cost, (&old(staged)@[i],)),
    ensures
        out.is_none() ==> final(staged)@ == old(staged)@,
        out matches Some((waiters, writes, through)) ==> {
            let n = writes@.len();
            &&& 0 < n <= capacity && n <= old(staged)@.len()
            &&& waiters@.len() == n
            &&& final(staged)@ == old(staged)@.skip(n as int)
            &&& forall|i: int| 0 <= i < n ==> #[trigger] writes@[i] == old(staged)@[i].write
            &&& forall|i: int| 0 <= i < n ==> #[trigger] waiters@[i] == old(staged)@[i].work
        },
        forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) ==> {
            &&& out.is_none() == (capacity == 0 || items.len() == 0 || items[0].0.0 == 0)
            &&& out matches Some((_, writes, through)) ==> {
                let n = writes@.len();
                &&& fits(items, capacity, limit, n as int)
                &&& forall|k: int| #[trigger] fits(items, capacity, limit, k) ==> k <= n
                &&& through.0 == items[0].0.0 + n - 1
            }
        },
))]
pub(crate) fn drain<Q, W, Stamp: Fn(&W) -> (Lsn, WriterEpoch), Cost: Fn(&Staged<Q, W>) -> u64>(
    staged: &mut VecDeque<Staged<Q, W>>, capacity: usize, limit: u64, stamp: Stamp, cost: Cost,
) -> Option<(Vec<Q>, Vec<W>, Lsn)> {
    if capacity == 0 || staged.len() == 0 { return None; }
    let (first, epoch) = stamp(&staged[0].write);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(call_ensures(stamp, (&old(staged)@[0].write,), (first, epoch)));
        assert forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) implies
            first == items[0].0 && epoch == items[0].1 by {}
    }
    if first.0 == 0 { return None; }
    let size = staged.len().min(capacity);
    let mut waiters = Vec::with_capacity(size);
    let mut writes = Vec::with_capacity(size);
    let mut total = 0u64;
    let mut through = first;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|items: Seq<Item>| #[trigger] bytes(items, 0) == 0 by { reveal(bytes); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|i: int| 0 <= i < old(staged)@.len() ==> #[trigger] call_requires(stamp, (&old(staged)@[i].write,)),
            forall|i: int| 0 <= i < old(staged)@.len() ==> #[trigger] call_requires(cost, (&old(staged)@[i],)),
            call_ensures(stamp, (&old(staged)@[0].write,), (first, epoch)),
            0 < size <= old(staged)@.len(),
            size <= capacity,
            size == old(staged)@.len() || size == capacity,
            first.0 > 0,
            writes@.len() <= size,
            waiters@.len() == writes@.len(),
            writes@.len() == 0 ==> total == 0,
            staged@ == old(staged)@.skip(writes@.len() as int),
            writes@.len() > 0 ==> through.0 == first.0 + writes@.len() - 1,
            forall|i: int| 0 <= i < writes@.len() ==> #[trigger] writes@[i] == old(staged)@[i].write,
            forall|i: int| 0 <= i < waiters@.len() ==> #[trigger] waiters@[i] == old(staged)@[i].work,
            forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) ==> {
                &&& first == items[0].0 && epoch == items[0].1
                &&& total == bytes(items, writes@.len() as int)
                &&& writes@.len() > 0 ==> fits(items, capacity, limit, writes@.len() as int)
            },
        ensures
            0 < writes@.len(),
            forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) ==>
                !fits(items, capacity, limit, writes@.len() as int + 1),
        decreases size - writes.len(),
    ))]
    while writes.len() < size {
        #[cfg(verus_keep_ghost)]
        proof! { assert(staged@[0] == old(staged)@[writes@.len() as int]); }
        let (at, writer) = if writes.is_empty() { (first, epoch) } else { stamp(&staged[0].write) };
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = writes@.len() as int;
            assert(call_ensures(stamp, (&old(staged)@[i].write,), (at, writer)));
            assert forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) implies
                at == items[i].0 && writer == items[i].1 by {}
        }
        if !admits_entry(first, writes.len(), at, epoch, writer) { break; }
        let estimate = cost(&staged[0]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let i = writes@.len() as int;
            assert(call_ensures(cost, (&old(staged)@[i],), estimate));
            assert forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) implies
                estimate == items[i].2 && bytes(items, i + 1) == total + estimate by { reveal(bytes); }
        }
        let Some(next) = total.checked_add(estimate) else { break; };
        if !writes.is_empty() && next > limit { break; }
        let Staged { work, write } = staged.pop_front().unwrap();
        total = next;
        through = at;
        waiters.push(work);
        writes.push(write);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(staged@ =~= old(staged)@.skip(writes@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|items: Seq<Item>| #[trigger] measured(old(staged)@, stamp, cost, items) implies
            (forall|k: int| #[trigger] fits(items, capacity, limit, k) ==> k <= writes@.len()) by {
            maximal(items, capacity, limit, writes@.len() as int);
        }
    }
    Some((waiters, writes, through))
}

#[test]
fn rejected_lookahead_keeps_both_roles_of_the_next_item() {
    let item = |at, work| Staged { work, write: (Lsn(at), WriterEpoch(7)) };
    let stamp = |write: &(Lsn, WriterEpoch)| *write;
    let group = |at: &[u64]| at.iter().map(|&at| (Lsn(at), WriterEpoch(7))).collect::<Vec<_>>();
    let mut staged = VecDeque::from([item(8, 41), item(9, 42), item(10, 43)]);
    let (waiters, writes, end) = drain(&mut staged, 3, u64::MAX, stamp, |_| 1 << 63).unwrap();
    assert_eq!((waiters, writes, end), (vec![41], group(&[8]), Lsn(8)));
    let (waiters, writes, end) = drain(&mut staged, 2, 6, stamp, |_| 3).unwrap();
    assert_eq!((waiters, writes, end), (vec![42, 43], group(&[9, 10]), Lsn(10)));
    let mut last = VecDeque::from([item(u64::MAX, 1), item(u64::MAX, 2)]);
    let (waiters, _, end) = drain(&mut last, 2, 0, stamp, |_| 0).unwrap();
    assert_eq!((waiters, end), (vec![1], Lsn(u64::MAX)));
    assert_eq!(last[0].work, 2);
    let mut zero = VecDeque::from([item(0, 9)]);
    assert!(drain(&mut zero, 1, 1, stamp, |_| 1).is_none());
    assert_eq!(zero[0].work, 9);
}
