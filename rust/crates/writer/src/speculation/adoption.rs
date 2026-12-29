//! Serial acknowledgement after a control, witness or reservation anchor.

#![allow(unexpected_cfgs)]

use super::order::{self, Pending, Queue};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_storage_encoding::position::TransactionKey;

#[cfg(verus_keep_ghost)]
use vstd::{pervasive::cloned, prelude::*};

pub(super) type Adopted<D, R = rtdb_submit::submit::Refusal, Rg = rtdb_submit::submit::Guard> =
    (D, Receipt<R, Rg>, TransactionKey, Option<[u8; 32]>);

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn quiet<B, M>(q: Seq<Pending<B, M>>, through: u64) -> bool {
        q.len() == 0 || q[0].cut_value().basis.version.0 > through
    }

    pub(super) open spec fn owned<B, M, D, R, Rg>(entry: Pending<B, M>, row: Adopted<D, R, Rg>) -> bool {
        entry.parts().0.owns(entry.cut_value(), row.2, row.1, row.3)
    }

    pub(super) open spec fn head<D, R, Rg>(initial: D, rows: Seq<Adopted<D, R, Rg>>, n: int) -> D {
        if n == 0 { initial } else { rows[n - 1].0 }
    }

    /// The callback sees the preceding result, including every intervening
    /// control effect, and the original pending entry at that position.
    pub(super) open spec fn chain<B, M, D, R, Rg, E, F: Fn(D, &Pending<B, M>) -> Result<Adopted<D, R, Rg>, E>>(
        initial: D, q: Seq<Pending<B, M>>, through: u64, step: F, rows: Seq<Adopted<D, R, Rg>>,
    ) -> bool {
        &&& rows.len() <= q.len()
        &&& forall|i: int| #![trigger q[i]] #![trigger rows[i]] 0 <= i < rows.len() ==> {
            let p = q[i];
            let row = rows[i];
            &&& p.cut_value().basis.version.0 <= through
            &&& call_ensures(step, (head(initial, rows, i), &p), Ok(row))
            &&& owned(p, row)
        }
    }

    pub(super) open spec fn failed<B, M, D, R, Rg, E, F: Fn(D, &Pending<B, M>) -> Result<Adopted<D, R, Rg>, E>, G: Fn() -> E>(
        initial: D, q: Seq<Pending<B, M>>, through: u64, step: F, invalid: G, rows: Seq<Adopted<D, R, Rg>>, error: E,
    ) -> bool {
        let n = rows.len() as int;
        let p = q[n];
        let before = head(initial, rows, n);
        &&& chain(initial, q, through, step, rows)
        &&& n < q.len()
        &&& p.cut_value().basis.version.0 <= through
        &&& (call_ensures(step, (before, &p), Err(error))
            || (call_ensures(invalid, (), error) && exists|row: Adopted<D, R, Rg>|
                #[trigger] call_ensures(step, (before, &p), Ok(row)) && !owned(p, row)))
    }

    #[verifier::opaque]
    pub(super) open spec fn rejected<B, M, D: Clone, R, Rg, E, F: Fn(D, &Pending<B, M>) -> Result<Adopted<D, R, Rg>, E>, G: Fn() -> E>(
        durable: D, q: Seq<Pending<B, M>>, through: u64, step: F, invalid: G, error: E,
    ) -> bool {
        exists|initial: D, rows: Seq<Adopted<D, R, Rg>>|
            #[trigger] failed(initial, q, through, step, invalid, rows, error) && cloned(durable, initial)
    }

    #[verifier::opaque]
    pub(super) open spec fn prepared<B, M, D: Clone, R, Rg, E, F: Fn(D, &Pending<B, M>) -> Result<Adopted<D, R, Rg>, E>>(
        durable: D, q: Seq<Pending<B, M>>, through: u64, step: F, receipts: Seq<Receipt<R, Rg>>, after: D,
    ) -> bool {
        let n = receipts.len() as int;
        &&& n <= q.len()
        &&& n < q.len() ==> q[n].cut_value().basis.version.0 > through
        &&& order::ordered(q) ==> forall|i: int| 0 <= i < q.len() ==>
            ((i < n) == ((#[trigger] q[i]).cut_value().basis.version.0 <= through))
        &&& exists|initial: D, rows: Seq<Adopted<D, R, Rg>>| {
            &&& cloned(durable, initial)
            &&& #[trigger] chain(initial, q, through, step, rows)
            &&& receipts == rows.map_values(|r: Adopted<D, R, Rg>| r.1)
            &&& after == head(initial, rows, n)
        }
    }

}

/// A boundary on a gap includes every preceding decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (i < q@.len() && q@[i as int].cut_value().basis.version.0 <= through),
))]
fn eligible<B, M>(q: &Queue<B, M>, i: usize, through: u64) -> bool {
    i < q.entries().len() && q.entries()[i].position() <= through
}

/// Immutable borrows keep every pending decision available until all steps
/// have succeeded. Do not copy the durable state for an empty prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|state: D, entry: Pending<B, M>| #[trigger] call_requires(step, (state, &entry)),
        call_requires(invalid, ()),
    ensures
        (out matches Ok((_, receipts)) && receipts@.len() == 0) == quiet(q@, through),
        out matches Err(e) ==> rejected(*durable, q@, through, step, invalid, e),
        out matches Ok((candidate, receipts)) ==> {
            &&& receipts@.len() <= q@.len()
            &&& candidate.is_none() == (receipts@.len() == 0)
            &&& prepared(*durable, q@, through, step, receipts@,
                match candidate { Some(state) => state, None => *durable })
        },
))]
fn prepare<B, M, D: Clone, R, Rg, E, F, G>(
    q: &Queue<B, M>, through: u64, durable: &D, step: F, invalid: G,
) -> Result<(Option<D>, Vec<Receipt<R, Rg>>), E>
where
    F: Fn(D, &Pending<B, M>) -> Result<Adopted<D, R, Rg>, E>,
    G: Fn() -> E,
{
    let mut receipts = Vec::new();
    let mut candidate = None;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost mut initial = *durable;
        let ghost mut rows = Seq::<Adopted<D, R, Rg>>::empty();
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            candidate.is_none() == (rows.len() == 0),
            cloned(*durable, initial),
            chain(initial, q@, through, step, rows),
            receipts@ == rows.map_values(|r: Adopted<D, R, Rg>| r.1),
            candidate matches Some(state) ==> state == head(initial, rows, rows.len() as int),
            candidate.is_none() ==> initial == *durable,
            forall|s: D, p: Pending<B, M>| #[trigger] call_requires(step, (s, &p)),
            call_requires(invalid, ()),
        decreases q@.len() - receipts.len(),
    ))]
    while eligible(q, receipts.len(), through) {
        let state = match candidate {
            Some(previous) => previous,
            None => durable.clone(),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(rejected);
            if rows.len() == 0 { initial = state; }
            assert(state == head(initial, rows, rows.len() as int));
            assert(!quiet(q@, through));
        }
        let entry = &q.entries()[receipts.len()];
        let (next, receipt, write, namespace) = match step(state, entry) {
            Ok(row) => row,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(call_ensures(step, (state, entry), Err(error)));
                    assert(failed(initial, q@, through, step, invalid, rows, error));
                    assert(rejected(*durable, q@, through, step, invalid, error));
                }
                return Err(error);
            }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost row = (next, receipt, write, namespace); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(call_ensures(step, (state, entry), Ok(row))); }
        if !entry.owns(write, &receipt, namespace) {
            let error = invalid();
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(!owned(*entry, row));
                assert(failed(initial, q@, through, step, invalid, rows, error));
                assert(rejected(*durable, q@, through, step, invalid, error));
            }
            return Err(error);
        }
        candidate = Some(next);
        receipts.push(receipt);
        #[cfg(verus_keep_ghost)]
        proof! {
            rows = rows.push(row);
            assert(chain(initial, q@, through, step, rows));
            assert(receipts@ =~= rows.map_values(|r: Adopted<D, R, Rg>| r.1));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(prepared);
        let n = rows.len() as int;
        assert(n < q@.len() ==> q@[n].cut_value().basis.version.0 > through);
        assert((n == 0) == quiet(q@, through));
        if order::ordered(q@) {
            assert forall|i: int| 0 <= i < q@.len() implies
                ((i < n) == ((#[trigger] q@[i]).cut_value().basis.version.0 <= through)) by {
                if i > n {
                    assert(q@[i].cut_value().basis.version.0 > q@[n].cut_value().basis.version.0);
                }
            }
        }
        assert(prepared(*durable, q@, through, step, receipts@, head(initial, rows, n)));
    }
    Ok((candidate, receipts))
}

/// All fallible work precedes the first retirement. A rejected suffix leaves
/// the original durable state and the complete retry index in force.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|state: D, entry: Pending<B, M>| #[trigger] call_requires(step, (state, &entry)),
        call_requires(invalid, ()),
    ensures
        old(q).indexed() ==> final(q).indexed(),
        order::ordered(old(q)@) ==> order::ordered(final(q)@),
        out.is_err() ==> *final(q) == *old(q) && *final(durable) == *old(durable),
        (out matches Ok(receipts) && receipts@.len() == 0) == quiet(old(q)@, through),
        out matches Err(e) ==> rejected(*old(durable), old(q)@, through, step, invalid, e),
        out matches Ok(receipts) ==> {
            let n = receipts@.len() as int;
            &&& final(q)@ == old(q)@.skip(n)
            &&& n == 0 ==> *final(durable) == *old(durable) && *final(q) == *old(q)
            &&& prepared(*old(durable), old(q)@, through, step, receipts@, *final(durable))
        },
))]
pub(super) fn apply<B, M, D: Clone, R, Rg, E, F, G>(
    q: &mut Queue<B, M>, through: u64, durable: &mut D, step: F, invalid: G,
) -> Result<Vec<Receipt<R, Rg>>, E>
where
    F: Fn(D, &Pending<B, M>) -> Result<Adopted<D, R, Rg>, E>,
    G: Fn() -> E,
{
    let (candidate, receipts) = prepare(q, through, durable, step, invalid)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(q@ =~= old(q)@.skip(0)); }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= receipts@.len() <= old(q)@.len(),
            i == 0 ==> *q == *old(q),
            old(q).indexed() ==> q.indexed(),
            order::ordered(old(q)@) ==> order::ordered(q@),
            q@ == old(q)@.skip(i as int),
        decreases receipts.len() - i,
    ))]
    while i < receipts.len() {
        let _ = order::pop(q, order::End::First);
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(q@ =~= old(q)@.skip(i as int)); }
    }
    if let Some(state) = candidate { *durable = state; }
    Ok(receipts)
}
