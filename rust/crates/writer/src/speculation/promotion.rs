//! Match the acknowledged frames to the pending decisions before promotion.

#![allow(unexpected_cfgs)]

use super::{Entry, InFlight, Lsn, PendingQueue, Record, StagedFrame, Version, applied};
use crate::acknowledged::Frame;

#[cfg(verus_keep_ghost)]
use {super::order, rtdb_tx::transact::Receipt, rtdb_value::position::TransactionKey, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {
    #[verifier::reject_recursive_types(W)]
    pub(super) struct Observation<W> {
        pub issued: spec_fn(W) -> (Lsn, Version, Entry<Record>),
        pub decision: spec_fn(InFlight) -> (TransactionKey, Receipt, Option<[u8; 32]>),
    }

    impl<W> Observation<W> {
        #[verifier::prophetic]
        pub(super) open spec fn describes<I, F>(self, inspect: I, open: F) -> bool
            where I: Fn(&InFlight) -> applied::Opening<'_>,
                  F: Fn(&mut W) -> (Lsn, Version, &mut Entry<Record>),
        {
            &&& forall|p: InFlight| #[trigger] call_requires(inspect, (&p,))
            &&& forall|p: InFlight, x: applied::Opening| #[trigger] call_ensures(inspect, (&p,), x)
                ==> (self.decision)(p) == (x.1, *x.2, x.3)
            &&& forall|w: &mut W| #[trigger] call_requires(open, (w,))
            &&& forall|w: &mut W, x: (Lsn, Version, &mut Entry<Record>)| #[trigger] call_ensures(open, (w,), x) ==> {
                &&& (self.issued)(*w) == (x.0, x.1, *x.2)
                &&& (self.issued)(*final(w)) == (x.0, x.1, *final(x.2))
                &&& *final(x.2) == *x.2 ==> *final(w) == *w
            }
        }

        pub(super) open spec fn matches(self, p: InFlight, w: W) -> bool {
            let (write, receipt, namespace) = (self.decision)(p);
            &&& p.cut_value().basis.version == (self.issued)(w).1
            &&& p.parts().0.owns(p.cut_value(), write, receipt, namespace)
        }

        pub(super) open spec fn covered(self, q: Seq<InFlight>, frames: Seq<Frame<W>>) -> bool {
            &&& 0 < frames.len() <= q.len()
            &&& forall|i: int| 0 <= i < frames.len() ==> #[trigger] self.matches(q[i], frames[i].write)
        }

        pub(super) open spec fn paired(self, p: InFlight, frame: Frame<W>, row: StagedFrame) -> bool {
            let (at, _, entry) = (self.issued)(frame.write);
            &&& row.at == at
            &&& *row.entry == entry
            &&& row.charge == frame.charge
            &&& *row.batch == p.parts().1
            &&& *row.write == *p.parts().2
            &&& *row.meta == p.parts().3
        }
        #[verifier::prophetic]
        pub(super) open spec fn bound(self, p: InFlight, before: Frame<W>, after: Frame<W>, row: StagedFrame) -> bool {
            &&& self.matches(p, before.write)
            &&& self.paired(p, before, row)
            &&& (self.issued)(after.write) == (row.at, p.cut_value().basis.version, *final(row.entry))
            &&& after.charge == before.charge
            &&& after.digest == before.digest
            &&& *final(row.entry) == *row.entry ==> after == before
        }
    }
}

/// Successful pairing lends each entry exactly once to the transaction
/// fold. A failed pairing leaves every frame available for replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obs@.describes(inspect, open),
    ensures
        out.is_some() == obs@.covered(q@, old(writes)@),
        final(writes)@.len() == old(writes)@.len(),
        out.is_none() ==> final(writes)@ == old(writes)@,
        out matches Some(rows) ==> {
            &&& rows@.len() == old(writes)@.len()
            &&& order::ordered(q@) ==> order::exact(q@, rows@.len() as int,
                (obs@.issued)(old(writes)@.last().write).1)
            &&& forall|i: int| 0 <= i < rows@.len() ==>
                obs@.bound(q@[i], old(writes)@[i], final(writes)@[i], #[trigger] rows@[i])
        },
))]
pub(super) fn pair<'a, W: 'a, I, F>(
    q: &'a PendingQueue, writes: &'a mut [Frame<W>], inspect: I, open: F,
    #[cfg(verus_keep_ghost)] obs: Ghost<Observation<W>>,
) -> Option<Vec<StagedFrame<'a>>>
where
    I: Fn(&InFlight) -> applied::Opening<'_> + Copy,
    F: Fn(&mut W) -> (Lsn, Version, &mut Entry<Record>),
{
    let count = writes.len();
    if count == 0 || count > q.entries().len() { return None; }
    let mut rows = Vec::with_capacity(count);
    let mut rest = writes;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obs@.describes(inspect, open),
            0 < count <= q@.len(),
            old(writes)@.len() == count,
            final(writes)@.len() == rows@.len() + final(rest)@.len(),
            rows@.len() + rest@.len() == count,
            rest@ == old(writes)@.skip(rows@.len() as int),
            final(rest)@ == final(writes)@.skip(rows@.len() as int),
            forall|i: int| #![trigger rows@[i]] #![trigger obs@.matches(q@[i], old(writes)@[i].write)]
                0 <= i < rows@.len() ==>
                    obs@.bound(q@[i], old(writes)@[i], final(writes)@[i], rows@[i]),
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
        let (at, version, entry) = open(&mut frame.write);
        let valid = pending.position() == version.0 && pending.owns_original(inspect);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((obs@.issued)(prior.write) == (at, version, *entry));
            assert((obs@.issued)(final(writes)@[i].write) == (at, version, *final(entry)));
            assert(*final(entry) == *entry ==> final(writes)@[i] == prior);
            assert(valid == obs@.matches(q@[i], prior.write));
        }
        if !valid {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(has_resolved(rows));
                assert(*final(entry) == *entry);
                assert(final(rest)@ == rest@);
                assert forall|j: int| 0 <= j < count implies final(writes)@[j] == old(writes)@[j] by {
                    if j < i {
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
        let (batch, write, meta) = pending.contents();
        rows.push(StagedFrame { at, entry, charge: frame.charge, batch, write, meta });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(obs@.paired(q@[i], prior, rows@[i]));
            assert(q@[i].cut_value().basis.version == version);
            assert((obs@.issued)(final(writes)@[i].write)
                    == (rows@[i].at, q@[i].cut_value().basis.version, *final(rows@[i].entry)));
            assert(*final(rows@[i].entry) == *rows@[i].entry ==> final(writes)@[i] == prior);
            assert(obs@.bound(q@[i], prior, final(writes)@[i], rows@[i]));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if order::ordered(q@) {
            let last = count as int - 1;
            assert(obs@.matches(q@[last], old(writes)@[last].write));
            let through = (obs@.issued)(old(writes)@.last().write).1;
            assert(q@[last].cut_value().basis.version == through);
            assert forall|i: int| 0 <= i < q@.len() implies
                ((i < count) == ((#[trigger] q@[i]).cut_value().basis.version.0 <= through.0)) by {}
        }
    }
    Some(rows)
}
