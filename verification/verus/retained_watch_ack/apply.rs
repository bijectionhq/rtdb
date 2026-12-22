//! What a writer can conclude from the production installation result.

use super::{applied, line::Version, order, receipt::Receipt};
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

}
