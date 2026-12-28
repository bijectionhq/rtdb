//! Match the acknowledged frames to the pending decisions before promotion.

#![allow(unexpected_cfgs)]

use super::{Append, InFlight, PendingQueue, StagedFrame, applied};
use crate::acknowledged::Frame;

#[cfg(verus_keep_ghost)]
use super::order;
#[cfg(verus_keep_ghost)]
use rtdb_tx_contract::receipt::Receipt;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::position::TransactionKey;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) struct Observation {
        pub decision: spec_fn(InFlight) -> (TransactionKey, Receipt, Option<[u8; 32]>),
    }

    impl Observation {
        pub(super) open spec fn describes<I>(self, inspect: I) -> bool
            where I: Fn(&InFlight) -> applied::Opening<'_>,
        {
            &&& forall|p: InFlight| #[trigger] call_requires(inspect, (&p,))
            &&& forall|p: InFlight, x: applied::Opening| #[trigger] call_ensures(inspect, (&p,), x)
                ==> (self.decision)(p) == (x.1, *x.2, x.3)
        }

        pub(super) open spec fn matches(self, p: InFlight, w: Append) -> bool {
            let (write, receipt, namespace) = (self.decision)(p);
            &&& p.cut_value().basis.version == w.opened().1
            &&& p.parts().0.owns(p.cut_value(), write, receipt, namespace)
        }

        pub(super) open spec fn covered(self, q: Seq<InFlight>, frames: Seq<Frame<Append>>) -> bool {
            &&& 0 < frames.len() <= q.len()
            &&& forall|i: int| 0 <= i < frames.len() ==> #[trigger] self.matches(q[i], frames[i].write)
        }

        pub(super) open spec fn paired(self, p: InFlight, frame: Frame<Append>, row: StagedFrame) -> bool {
            let (at, _, entry) = frame.write.opened();
            &&& row.at == at
            &&& *row.entry == entry
            &&& row.charge == frame.charge
            &&& *row.batch == p.parts().1
            &&& *row.meta == p.parts().2
        }
        #[verifier::prophetic]
        pub(super) open spec fn bound(self, p: InFlight, before: Frame<Append>, after: Frame<Append>, row: StagedFrame) -> bool {
            &&& self.matches(p, before.write)
            &&& self.paired(p, before, row)
            &&& after.write.opened() == (row.at, p.cut_value().basis.version, *final(row.entry))
            &&& after.write == before.write.replacing(*final(row.entry))
            &&& after.charge == before.charge
            &&& after.digest == before.digest
            &&& *final(row.entry) == *row.entry ==> after == before
        }
    }
}

/// Successful pairing lends each entry exactly once to the transaction
/// fold. A failed pairing leaves every frame available for replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|p: InFlight| #[trigger] call_requires(inspect, (&p,)),
    ensures
        final(writes)@.len() == old(writes)@.len(),
        out.is_none() ==> final(writes)@ == old(writes)@,
        out matches Some(rows) ==> {
            &&& rows@.len() == old(writes)@.len()
            &&& order::ordered(q@) ==> order::exact(q@, rows@.len() as int,
                old(writes)@.last().write.opened().1)
        },
        forall|obs: Observation| #[trigger] obs.describes(inspect) ==> {
            &&& out.is_some() == obs.covered(q@, old(writes)@)
            &&& out matches Some(rows) ==>
                forall|i: int| 0 <= i < rows@.len() ==>
                    obs.bound(q@[i], old(writes)@[i], final(writes)@[i], #[trigger] rows@[i])
        },
))]
pub(super) fn pair<'a, I>(
    q: &'a PendingQueue, writes: &'a mut [Frame<Append>], inspect: I,
) -> Option<Vec<StagedFrame<'a>>>
where
    I: Fn(&InFlight) -> applied::Opening<'_> + Copy,
{
    let count = writes.len();
    if count == 0 || count > q.entries().len() { return None; }
    let mut rows: Vec<StagedFrame<'a>> = Vec::with_capacity(count);
    let mut rest = writes;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|p: InFlight| #[trigger] call_requires(inspect, (&p,)),
            0 < count <= q@.len(),
            old(writes)@.len() == count,
            final(writes)@.len() == rows@.len() + final(rest)@.len(),
            rows@.len() + rest@.len() == count,
            rest@ == old(writes)@.skip(rows@.len() as int),
            final(rest)@ == final(writes)@.skip(rows@.len() as int),
            forall|i: int| 0 <= i < rows@.len() ==> {
                &&& (#[trigger] q@[i]).cut_value().basis.version == old(writes)@[i].write.opened().1
                &&& *final(rows@[i].entry) == *rows@[i].entry ==> final(writes)@[i] == old(writes)@[i]
            },
            forall|obs: Observation| #[trigger] obs.describes(inspect) ==>
                forall|i: int| #![trigger rows@[i]] #![trigger obs.matches(q@[i], old(writes)@[i].write)]
                    0 <= i < rows@.len() ==>
                        obs.bound(q@[i], old(writes)@[i], final(writes)@[i], rows@[i]),
        decreases rest@.len(),
    ))]
    while rest.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost incoming = final(rest)@; }
        let (frame, tail) = rest.split_first_mut().unwrap();
        #[cfg(verus_keep_ghost)]
        proof! { assert(incoming == seq![*final(frame)] + final(tail)@); }
        rest = tail;
        let pending = &q.entries()[rows.len()];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost i = rows@.len() as int;
            let ghost prior = old(writes)@[i];
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(*frame == prior);
            assert(incoming == final(writes)@.skip(i));
            assert(incoming[0] == *final(frame));
            assert(i < final(writes)@.len());
            assert(incoming[0] == final(writes)@[i]);
            assert(incoming.skip(1) =~= final(rest)@);
            assert(final(rest)@ =~= final(writes)@.skip(i + 1));
        }
        let (at, version, entry) = frame.write.promotion_entry();
        let valid = pending.position() == version.0 && pending.owns_original(inspect);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(prior.write.opened() == (at, version, *entry));
            assert(final(writes)@[i].write.opened() == (at, version, *final(entry)));
            assert(*final(entry) == *entry ==> final(writes)@[i] == prior);
            assert forall|obs: Observation| #[trigger] obs.describes(inspect) implies
                valid == obs.matches(q@[i], prior.write) by {}
        }
        if !valid {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(has_resolved(rows));
                assert(*final(entry) == *entry);
                assert(final(rest)@ == rest@);
                assert forall|j: int| 0 <= j < count implies final(writes)@[j] == old(writes)@[j] by {
                    if j < i {
                        assert(q@[j].cut_value().basis.version == old(writes)@[j].write.opened().1);
                        assert(has_resolved(rows@[j]));
                        assert(*final(rows@[j].entry) == *rows@[j].entry);
                    } else if j > i {
                        assert(final(writes)@[j] == final(rest)@[j - i - 1]);
                        assert(old(writes)@[j] == rest@[j - i - 1]);
                    }
                }
                assert(final(writes)@ =~= old(writes)@);
            }
            return None;
        }
        let (batch, meta) = pending.contents();
        rows.push(StagedFrame { at, entry, charge: frame.charge, batch, meta });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(q@[i].cut_value().basis.version == version);
            assert(final(writes)@[i].write.opened()
                    == (rows@[i].at, q@[i].cut_value().basis.version, *final(rows@[i].entry)));
            assert(*final(rows@[i].entry) == *rows@[i].entry ==> final(writes)@[i] == prior);
            assert forall|obs: Observation| #[trigger] obs.describes(inspect) implies
                obs.paired(q@[i], prior, rows@[i])
                && obs.bound(q@[i], prior, final(writes)@[i], rows@[i]) by {}
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if order::ordered(q@) {
            let last = count as int - 1;
            let through = old(writes)@.last().write.opened().1;
            assert(q@[last].cut_value().basis.version == through);
            assert forall|i: int| 0 <= i < q@.len() implies
                ((i < count) == ((#[trigger] q@[i]).cut_value().basis.version.0 <= through.0)) by {}
        }
    }
    Some(rows)
}
