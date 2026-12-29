//! Decide if the folded head can retire a pending transaction prefix.

#![allow(unexpected_cfgs)]

use super::order::{self, Pending, prefix};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_storage_encoding::{
    coord::{TimedCut, Version},
    position::{TransactionKey, same_tx_basis},
};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Failure { Receipt, Predecessor }

pub(super) type Head = (Version, TimedCut, Option<TransactionKey>);

pub(super) type Opening<'a, R = rtdb_submit::submit::Refusal, G = rtdb_submit::submit::Guard> =
    (Option<TransactionKey>, TransactionKey, &'a Receipt<R, G>, Option<[u8; 32]>);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<B, M> Pending<B, M> {
    /// Before application the original receipt is still inside the batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(inspect, (self,)),
        ensures exists|r: Opening<R, G>| #[trigger] call_ensures(inspect, (self,), r)
            && out == self.parts().0.owns(self.cut_value(), r.1, *r.2, r.3),
    ))]
    pub(super) fn owns_original<R, G, F: Fn(&Self) -> Opening<'_, R, G>>(&self, inspect: F) -> bool {
        let (_, write, receipt, namespace) = inspect(self);
        self.owns(write, receipt, namespace)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The transaction batch, staged write and nested receipt payloads
    /// are opaque here. Record their projection and the exact relation used
    /// to compare the original decision with the returned receipt.
    #[verifier::reject_recursive_types(D)]
    #[verifier::reject_recursive_types(R)]
    #[verifier::reject_recursive_types(G)]
    pub(super) struct Observation<D, R = rtdb_submit::submit::Refusal, G = rtdb_submit::submit::Guard> {
        pub head: spec_fn(D) -> Head,
        pub rows: Seq<(Option<TransactionKey>, TransactionKey, Receipt<R, G>, Option<[u8; 32]>)>,
        pub equal: spec_fn(Receipt<R, G>, Receipt<R, G>) -> bool,
    }

    impl<D, R, G> Observation<D, R, G> {
        pub(super) open spec fn describes<B, M, F, E, H>(
            self, q: Seq<Pending<B, M>>, inspect: F, same: E, view: H,
        ) -> bool
            where F: Fn(&Pending<B, M>) -> Opening<'_, R, G>, E: Fn(&Receipt<R, G>, &Receipt<R, G>) -> bool, H: Fn(&D) -> Head,
        {
            &&& forall|d: D| #[trigger] call_requires(view, (&d,))
            &&& forall|d: D, h: Head| #[trigger] call_ensures(view, (&d,), h) ==> h == (self.head)(d)
            &&& self.rows.len() == q.len()
            &&& forall|i: int| 0 <= i < q.len() ==> #[trigger] call_requires(inspect, (&q[i],))
            &&& forall|i: int, r: Opening<R, G>| 0 <= i < q.len() && #[trigger] call_ensures(inspect, (&q[i],), r)
                ==> self.rows[i] == (r.0, r.1, *r.2, r.3)
            &&& forall|a: Receipt<R, G>, b: Receipt<R, G>| #[trigger] call_requires(same, (&a, &b))
            &&& forall|a: Receipt<R, G>, b: Receipt<R, G>, yes: bool| #[trigger] call_ensures(same, (&a, &b), yes)
                ==> yes == (self.equal)(a, b)
        }

        pub(super) open spec fn source(self, before: Option<TransactionKey>, i: int) -> Option<TransactionKey> {
            if i == 0 { before } else { Some(self.rows[i - 1].1) }
        }

        pub(super) open spec fn matched<B, M>(
            self, q: Seq<Pending<B, M>>, receipts: Seq<Receipt<R, G>>, before: Option<TransactionKey>, n: int,
        ) -> bool {
            forall|i: int| #![trigger q[i]] #![trigger self.rows[i]] 0 <= i < n ==> {
                &&& self.rows[i].0 == self.source(before, i)
                &&& q[i].parts().0.owns(q[i].cut_value(), self.rows[i].1, receipts[i], self.rows[i].3)
                &&& (self.equal)(self.rows[i].2, receipts[i])
            }
        }

        pub(super) open spec fn accepts<B, M>(
            self, q: Seq<Pending<B, M>>, receipts: Seq<Receipt<R, G>>, through: Version, applied: Version,
            folded: TimedCut, before: Option<TransactionKey>, after: Option<TransactionKey>,
        ) -> bool {
            &&& ready(q, receipts.len() as int, through, applied, folded)
            &&& self.matched(q, receipts, before, receipts.len() as int)
            &&& self.source(before, receipts.len() as int) == after
        }

        pub(super) open spec fn stale_at<B, M>(
            self, q: Seq<Pending<B, M>>, receipts: Seq<Receipt<R, G>>, before: Option<TransactionKey>, i: int,
        ) -> bool {
            &&& 0 <= i < receipts.len()
            &&& self.matched(q, receipts, before, i)
            &&& self.rows[i].0 != self.source(before, i)
        }
    }

    pub(super) open spec fn ready<B, M>(
        q: Seq<Pending<B, M>>, n: int, through: Version, applied: Version, folded: TimedCut,
    ) -> bool {
        &&& 0 < n <= q.len()
        &&& q[n - 1].cut_value() == folded
        &&& folded.basis.version == through
        &&& applied == through
    }
}

/// An applied group must end at both the claimed version and the complete
/// installed cut. Reject this mismatch before opening a single staged write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ready(q@, count as int, through, applied, folded),
    out && order::ordered(q@) ==> order::exact(q@, count as int, through),
))]
fn at_head<B, M>(
    q: &order::Queue<B, M>, count: usize, through: Version, applied: Version, folded: TimedCut,
) -> bool {
    if applied.0 != through.0 { return false; }
    let Some(last) = prefix(q, count, through) else { return false; };
    last.basis.is_at(folded.basis.database_id(), folded.basis.position())
        && last.system_time.0 == folded.system_time.0
}

/// A stale predecessor takes priority over a malformed receipt at the
/// same position. An earlier failure always wins, including a bad endpoint.
/// The same value supplies the endpoint and replaces the durable state.
/// On failure neither the durable state nor the pending queue changes.
#[cfg_attr(verus_keep_ghost, verifier::rlimit(30))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|d: D| #[trigger] call_requires(view, (&d,)),
        forall|i: int| 0 <= i < old(q)@.len() ==> #[trigger] call_requires(inspect, (&old(q)@[i],)),
        forall|a: Receipt<R, G>, b: Receipt<R, G>| #[trigger] call_requires(same, (&a, &b)),
    ensures
        old(q).indexed() ==> final(q).indexed(),
        forall|obs: Observation<D, R, G>| #[trigger] obs.describes(old(q)@, inspect, same, view) ==> ({
            let (applied, folded, after) = (obs.head)(next);
            let before = (obs.head)(*old(durable)).2;
            &&& out.is_ok() == obs.accepts(old(q)@, receipts@, through, applied, folded, before, after)
            &&& (out == Err(Failure::Predecessor)) ==
                (ready(old(q)@, receipts@.len() as int, through, applied, folded)
                    && exists|i: int| #[trigger] obs.stale_at(old(q)@, receipts@, before, i))
        }),
        out.is_err() ==> final(q)@ == old(q)@ && *final(durable) == *old(durable),
        out matches Ok(drained) ==> {
            &&& *final(durable) == next
            &&& drained@ == old(q)@.take(receipts@.len() as int)
            &&& final(q)@ == old(q)@.skip(receipts@.len() as int)
            &&& order::ordered(old(q)@) ==> order::ordered(final(q)@)
                && order::ordered(drained@) && order::exact(old(q)@, receipts@.len() as int, through)
        },
))]
pub(super) fn commit<B, M, R, G, F, E, D, H>(
    q: &mut order::Queue<B, M>, receipts: &[Receipt<R, G>], through: Version,
    durable: &mut D, next: D, view: H, inspect: F, same: E,
) -> Result<Vec<Pending<B, M>>, Failure>
where
    F: Fn(&Pending<B, M>) -> Opening<'_, R, G>,
    E: Fn(&Receipt<R, G>, &Receipt<R, G>) -> bool,
    H: Fn(&D) -> Head,
{
    let (applied, folded, after) = view(&next);
    let before = view(durable).2;
    if !at_head(q, receipts.len(), through, applied, folded) {
        return Err(Failure::Receipt);
    }
    let mut predecessor = before;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            q@ == old(q)@,
            *durable == *old(durable),
            ready(q@, receipts@.len() as int, through, applied, folded),
            order::ordered(q@) ==> order::exact(q@, receipts@.len() as int, through),
            forall|d: D| #[trigger] call_requires(view, (&d,)),
            forall|j: int| 0 <= j < q@.len() ==> #[trigger] call_requires(inspect, (&q@[j],)),
            forall|a: Receipt<R, G>, b: Receipt<R, G>| #[trigger] call_requires(same, (&a, &b)),
            i <= receipts@.len(),
            forall|obs: Observation<D, R, G>| #[trigger] obs.describes(q@, inspect, same, view) ==> {
                &&& before == (obs.head)(*old(durable)).2
                &&& (applied, folded, after) == (obs.head)(next)
                &&& predecessor == obs.source(before, i as int)
                &&& obs.matched(q@, receipts@, before, i as int)
            },
        decreases receipts.len() - i,
    ))]
    while i < receipts.len() {
        let entry = &q.entries()[i];
        let receipt = &receipts[i];
        let (parent, key, decided, namespace) = inspect(entry);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(inspect, (entry,), (parent, key, decided, namespace)));
            assert forall|obs: Observation<D, R, G>| #[trigger] obs.describes(q@, inspect, same, view) implies
                obs.rows[i as int] == (parent, key, *decided, namespace) by {}
        }
        if !same_tx_basis(parent, predecessor) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|obs: Observation<D, R, G>| #[trigger] obs.describes(q@, inspect, same, view) implies
                    obs.stale_at(q@, receipts@, before, i as int) by {}
            }
            return Err(Failure::Predecessor);
        }
        if !entry.owns(key, receipt, namespace) || !same(decided, receipt) {
            return Err(Failure::Receipt);
        }
        predecessor = Some(key);
        i += 1;
    }
    if !same_tx_basis(predecessor, after) { return Err(Failure::Receipt); }
    *durable = next;
    Ok(order::retire(q, receipts.len()))
}
