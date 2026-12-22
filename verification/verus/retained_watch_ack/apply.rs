//! What a writer can conclude from the production installation result.

use super::{adoption, applied, line::Version, order, receipt::Receipt, TxKey};
use vstd::prelude::*;

verus! {

/// Use any state type, including every opaque policy and successor field.
/// The batch, initial durable state, replacement and returning receipts
/// may disagree at any position.
#[verifier::rlimit(30)]
fn installed<B, W, M, F, E, D, H>(
    q: &mut order::Queue<B, W, M>, receipts: &[Receipt], through: Version,
    durable: &mut D, next: D, view: H, inspect: F, same: E, obs: Ghost<applied::Observation<D>>,
)
    where F: Fn(&order::Pending<B, W, M>) -> applied::Opening<'_>, E: Fn(&Receipt, &Receipt) -> bool,
        H: Fn(&D) -> applied::Head,
    requires order::ordered(old(q)@), obs@.describes(old(q)@, inspect, same, view),
    ensures order::ordered(final(q)@), old(q).indexed() ==> final(q).indexed(),
{
    let ghost pending = q@;
    let ghost n = receipts@.len() as int;
    let ghost prior = *durable;
    let ghost before = (obs@.head)(prior).2;
    let ghost (applied, folded, after) = (obs@.head)(next);
    let result = applied::commit(q, receipts, through, durable, next, view, inspect, same, obs);
    assert(result.is_ok() == obs@.accepts(pending, receipts@, through, applied, folded, before, after));
    assert((result == Err(applied::Failure::Predecessor)) ==
        (applied::ready(pending, n, through, applied, folded) &&
            exists|i: int| #[trigger] obs@.stale_at(pending, receipts@, before, i)));
    let Ok(released) = result else {
        assert(q@ == pending && *durable == prior);
        return;
    };
    assert(*durable == next && (obs@.head)(*durable).0 == through);
    assert(released@ + q@ == pending);
    assert(0 < n && n == released@.len());
    assert(applied == through && released@.last().cut_value() == folded);
    assert forall|i: int| 0 <= i < n implies {
        let p = #[trigger] released@[i];
        let r = receipts@[i];
        let row = obs@.rows[i];
        &&& p.parts().0.key.wire() == r.key.wire()
        &&& p.parts().0.namespace == row.3
        &&& r.basis == p.cut_value().basis
        &&& r.system_time == p.cut_value().system_time
        &&& row.1.tx_id.0 as int == r.basis.version.0 as int
        &&& row.1.system_time == r.system_time
        &&& !r.request_local()
        &&& (obs@.equal)(row.2, r)
        &&& row.0 == if i == 0 { before } else { Some(obs@.rows[i - 1].1) }
        &&& r.basis.version.0 <= through.0
    } by {
        assert(released@[i] == pending[i]);
    }
    assert forall|i: int| 0 <= i < q@.len() implies
        (#[trigger] q@[i]).cut_value().basis.version.0 > through.0 by {
        assert(q@[i] == pending[n + i]);
    }
    // A group cannot be acknowledged beyond the signed transaction range,
    // even if the folded cut and the requested version agree there.
    assert(released@[n - 1] == pending[n - 1]);
    assert(through.0 <= i64::MAX);
    assert(after matches Some(k) && k.tx_id.0 as int == through.0 as int && k.system_time == folded.system_time);
}


/// The observation is exactly a successful answer with zero receipts.
/// A failed callback and a nonempty answer both fail that observation.
fn empty_probe<B, W, M, D: Clone, E, F, G>(
    q: &mut order::Queue<B, W, M>, through: u64, durable: &mut D, step: F, invalid: G,
) -> (quiet: bool)
    where F: Fn(D, &order::Pending<B, W, M>) -> Result<adoption::Adopted<D>, E>, G: Fn() -> E,
    requires
        forall|state: D, p: order::Pending<B, W, M>| #[trigger] call_requires(step, (state, &p)),
        call_requires(invalid, ()),
    ensures
        quiet == adoption::quiet(old(q)@, through),
        quiet ==> *final(q) == *old(q) && *final(durable) == *old(durable),
        old(q).indexed() ==> final(q).indexed(),
        order::ordered(old(q)@) ==> order::ordered(final(q)@),
{
    match adoption::apply(q, through, durable, step, invalid) {
        Ok(receipts) => receipts.len() == 0,
        Err(_) => false,
    }
}

/// For probes on the input queue the optional first position is sufficient
/// and necessary. The first occupied position of either input distinguishes
/// an empty queue, including when that position is u64::MAX.
proof fn quiet_iff<B, W, M, C, V, N>(
    xs: Seq<order::Pending<B, W, M>>, ys: Seq<order::Pending<C, V, N>>,
)
    ensures
        (forall|u: u64| #![trigger adoption::quiet(xs, u)] #![trigger adoption::quiet(ys, u)]
            adoption::quiet(xs, u) == adoption::quiet(ys, u))
        == ((xs.len() == 0) == (ys.len() == 0)
            && (xs.len() > 0 ==> xs[0].cut_value().basis.version == ys[0].cut_value().basis.version)),
{
    if xs.len() > 0 {
        assert(!adoption::quiet(xs, xs[0].cut_value().basis.version.0));
    }
    if ys.len() > 0 {
        assert(!adoption::quiet(ys, ys[0].cut_value().basis.version.0));
    }
}

/// Exactly the later pending slots remain occupied. Retrying any earlier
/// acknowledgement immediately afterwards cannot release the same slot twice.
pub(super) fn anchored<B, W, M, D: Clone, E, F, G>(
    q: &mut order::Queue<B, W, M>, through: u64, repeat: u64, probe: &TxKey,
    durable: &mut D, step: F, invalid: G, again: F, failure: G,
)
    where F: Fn(D, &order::Pending<B, W, M>) -> Result<adoption::Adopted<D>, E>, G: Fn() -> E,
    requires
        old(q).indexed(), order::ordered(old(q)@),
        forall|state: D, p: order::Pending<B, W, M>| #[trigger] call_requires(step, (state, &p)),
        forall|state: D, p: order::Pending<B, W, M>| #[trigger] call_requires(again, (state, &p)),
        call_requires(invalid, ()), call_requires(failure, ()),
    ensures final(q).indexed(), order::ordered(final(q)@),
{
    let ghost before = q@;
    let ghost prior = *durable;
    let result = adoption::apply(q, through, durable, step, invalid);
    let Ok(receipts) = result else {
        assert(*q == *old(q) && *durable == prior);
        return;
    };
    let ghost n = receipts@.len() as int;
    assert(n <= before.len() && forall|i: int| 0 <= i < before.len() ==>
        ((i < n) == ((#[trigger] before[i]).cut_value().basis.version.0 <= through))) by {
        reveal(adoption::prepared);
    }
    let present = q.is_deciding(probe);
    assert(present == (exists|i: int| 0 <= i < before.len() && {
        let p = #[trigger] before[i];
        &&& p.cut_value().basis.version.0 > through
        &&& p.parts().0.namespace == probe.namespace
        &&& p.parts().0.key.wire() == probe.key.wire()
    })) by {
        if present {
            let j = choose|j: int| 0 <= j < q@.len() && {
                let k = (#[trigger] q@[j]).parts().0;
                k.namespace == probe.namespace && k.key.wire() == probe.key.wire()
            };
            assert(before[n + j] == q@[j]);
        } else {
            assert forall|i: int| 0 <= i < before.len() && (#[trigger] before[i]).cut_value().basis.version.0 > through
                implies before[i].parts().0.namespace != probe.namespace || before[i].parts().0.key.wire() != probe.key.wire() by {
                assert(q@[i - n] == before[i]);
            }
        }
    }
    let ghost kept = *q;
    let ghost installed = *durable;
    let empty = empty_probe(q, repeat, durable, again, failure);
    assert(empty == !(exists|i: int| 0 <= i < before.len()
        && through < (#[trigger] before[i]).cut_value().basis.version.0 <= repeat)) by {
        if empty {
            assert forall|i: int| 0 <= i < before.len() && through < (#[trigger] before[i]).cut_value().basis.version.0
                implies before[i].cut_value().basis.version.0 > repeat by {
                assert(kept@[i - n] == before[i]);
                assert(kept@[0].cut_value().basis.version.0 <= kept@[i - n].cut_value().basis.version.0);
            }
        } else {
            assert(kept@[0] == before[n]);
        }
    }
    assert(repeat <= through ==> empty && *q == kept && *durable == installed);
}

}
