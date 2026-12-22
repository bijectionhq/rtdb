//! Decide if the folded head can retire a pending transaction prefix.

#![allow(unexpected_cfgs)]

use super::order::{self, Pending, prefix};
use rtdb_tx::transact::Receipt;
use rtdb_value::{
    coord::{TimedCut, Version},
    position::{TransactionKey, same_tx_basis},
};
use std::collections::VecDeque;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Failure<R> { Receipt, Predecessor, Install(R) }

pub(super) type Opening<'a> = (Option<TransactionKey>, TransactionKey, &'a Receipt, Option<[u8; 32]>);

impl<B, W, M> Pending<B, W, M> {
    /// Before application the original receipt is still inside the batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(inspect, (self,)),
        ensures exists|r: Opening| #[trigger] call_ensures(inspect, (self,), r)
            && out == self.parts().0.owns(self.cut_value(), r.1, *r.2, r.3),
    ))]
    pub(super) fn owns_original<F: Fn(&Self) -> Opening<'_>>(&self, inspect: F) -> bool {
        let (_, write, receipt, namespace) = inspect(self);
        self.owns(write, receipt, namespace)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The transaction batch, staged write and nested receipt payloads
    /// are opaque here. Record their projection and the exact relation used
    /// to compare the original decision with the returned receipt.
    pub(super) struct Observation {
        pub rows: Seq<(Option<TransactionKey>, TransactionKey, Receipt, Option<[u8; 32]>)>,
        pub equal: spec_fn(Receipt, Receipt) -> bool,
    }

    impl Observation {
        pub(super) open spec fn describes<B, W, M, F, E>(
            self, q: Seq<Pending<B, W, M>>, inspect: F, same: E,
        ) -> bool
            where F: Fn(&Pending<B, W, M>) -> Opening<'_>, E: Fn(&Receipt, &Receipt) -> bool,
        {
            &&& self.rows.len() == q.len()
            &&& forall|i: int| 0 <= i < q.len() ==> #[trigger] call_requires(inspect, (&q[i],))
            &&& forall|i: int, r: Opening| 0 <= i < q.len() && #[trigger] call_ensures(inspect, (&q[i],), r)
                ==> self.rows[i] == (r.0, r.1, *r.2, r.3)
            &&& forall|a: Receipt, b: Receipt| #[trigger] call_requires(same, (&a, &b))
            &&& forall|a: Receipt, b: Receipt, yes: bool| #[trigger] call_ensures(same, (&a, &b), yes)
                ==> yes == (self.equal)(a, b)
        }

        pub(super) open spec fn source(self, before: Option<TransactionKey>, i: int) -> Option<TransactionKey> {
            if i == 0 { before } else { Some(self.rows[i - 1].1) }
        }

        pub(super) open spec fn matched<B, W, M>(
            self, q: Seq<Pending<B, W, M>>, receipts: Seq<Receipt>, before: Option<TransactionKey>, n: int,
        ) -> bool {
            forall|i: int| #![trigger q[i]] #![trigger self.rows[i]] 0 <= i < n ==> {
                &&& self.rows[i].0 == self.source(before, i)
                &&& q[i].parts().0.owns(q[i].cut_value(), self.rows[i].1, receipts[i], self.rows[i].3)
                &&& (self.equal)(self.rows[i].2, receipts[i])
            }
        }

        pub(super) open spec fn accepts<B, W, M>(
            self, q: Seq<Pending<B, W, M>>, receipts: Seq<Receipt>, through: Version, applied: Version,
            folded: TimedCut, before: Option<TransactionKey>, after: Option<TransactionKey>,
        ) -> bool {
            &&& ready(q, receipts.len() as int, through, applied, folded)
            &&& self.matched(q, receipts, before, receipts.len() as int)
            &&& self.source(before, receipts.len() as int) == after
        }

        pub(super) open spec fn stale_at<B, W, M>(
            self, q: Seq<Pending<B, W, M>>, receipts: Seq<Receipt>, before: Option<TransactionKey>, i: int,
        ) -> bool {
            &&& 0 <= i < receipts.len()
            &&& self.matched(q, receipts, before, i)
            &&& self.rows[i].0 != self.source(before, i)
        }
    }

    pub(super) open spec fn ready<B, W, M>(
        q: Seq<Pending<B, W, M>>, n: int, through: Version, applied: Version, folded: TimedCut,
    ) -> bool {
        &&& 0 < n <= q.len()
        &&& q[n - 1].cut_value() == folded
        &&& folded.basis.version == through
        &&& applied == through
    }
}

/// A stale predecessor takes priority over a malformed receipt at the
/// same position. An earlier failure always wins, including a bad endpoint.
/// Only a full match authorizes installation. A failed installation
/// leaves the entire pending queue available.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        obs@.describes(old(q)@, inspect, same),
        obs@.accepts(old(q)@, receipts@, through, applied, folded, before, after) ==> call_requires(install, ()),
    ensures
        (out.is_ok() || out matches Err(Failure::Install(_))) ==
            obs@.accepts(old(q)@, receipts@, through, applied, folded, before, after),
        (out == Err(Failure::Predecessor)) ==
            (ready(old(q)@, receipts@.len() as int, through, applied, folded)
                && exists|i: int| #[trigger] obs@.stale_at(old(q)@, receipts@, before, i)),
        out matches Err(Failure::Install(e)) ==> call_ensures(install, (), Err(e)),
        out.is_err() ==> final(q)@ == old(q)@,
        out matches Ok(drained) ==> {
            &&& exists|r: Result<(), R>| #[trigger] call_ensures(install, (), r) && r.is_ok()
            &&& drained@ == old(q)@.take(receipts@.len() as int)
            &&& final(q)@ == old(q)@.skip(receipts@.len() as int)
            &&& order::ordered(old(q)@) ==> order::ordered(final(q)@)
                && order::ordered(drained@) && order::exact(old(q)@, receipts@.len() as int, through)
        },
))]
pub(super) fn commit<B, W, M, F, E, I, R>(
    q: &mut VecDeque<Pending<B, W, M>>, receipts: &[Receipt], through: Version,
    applied: Version, folded: TimedCut, before: Option<TransactionKey>, after: Option<TransactionKey>,
    inspect: F, same: E, install: I,
    #[cfg(verus_keep_ghost)] obs: Ghost<Observation>,
) -> Result<Vec<Pending<B, W, M>>, Failure<R>>
where
    F: Fn(&Pending<B, W, M>) -> Opening<'_>,
    E: Fn(&Receipt, &Receipt) -> bool,
    I: FnOnce() -> Result<(), R>,
{
    if applied.0 != through.0 { return Err(Failure::Receipt); }
    let Some(last) = prefix(q, receipts.len(), through) else { return Err(Failure::Receipt); };
    if !last.basis.is_at(folded.basis.database_id(), folded.basis.position())
        || last.system_time.0 != folded.system_time.0
    {
        return Err(Failure::Receipt);
    }
    let mut predecessor = before;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            q@ == old(q)@,
            ready(q@, receipts@.len() as int, through, applied, folded),
            order::ordered(q@) ==> order::exact(q@, receipts@.len() as int, through),
            obs@.describes(q@, inspect, same),
            i <= receipts@.len(),
            predecessor == obs@.source(before, i as int),
            obs@.matched(q@, receipts@, before, i as int),
        decreases receipts.len() - i,
    ))]
    while i < receipts.len() {
        let entry = &q[i];
        let receipt = &receipts[i];
        let (parent, key, decided, namespace) = inspect(entry);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(inspect, (entry,), (parent, key, decided, namespace)));
            assert(obs@.rows[i as int] == (parent, key, *decided, namespace));
        }
        if !same_tx_basis(parent, predecessor) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(obs@.stale_at(q@, receipts@, before, i as int)); }
            return Err(Failure::Predecessor);
        }
        if !entry.owns(key, receipt, namespace) || !same(decided, receipt) {
            return Err(Failure::Receipt);
        }
        predecessor = Some(key);
        i += 1;
    }
    if !same_tx_basis(predecessor, after) { return Err(Failure::Receipt); }
    let installed = install();
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(install, (), installed)); }
    if let Err(error) = installed { return Err(Failure::Install(error)); }
    Ok(order::retire(q, receipts.len()))
}
