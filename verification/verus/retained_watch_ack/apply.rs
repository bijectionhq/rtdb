//! What a writer can conclude from the production installation result.

use super::{applied, cut::TimedCut, line::Version, order, position::TransactionKey, receipt::Receipt};
use std::collections::VecDeque;
use vstd::prelude::*;

verus! {

/// Supply any outcome of rebase. Neither the order of the returned receipts
/// nor a successful install nor the identity of the last live key is assumed.
fn installed<B, W, M, F, E, R>(
    q: &mut VecDeque<order::Pending<B, W, M>>, receipts: &[Receipt], through: Version,
    applied: Version, folded: TimedCut, before: Option<TransactionKey>, after: Option<TransactionKey>,
    inspect: F, same: E, rebase: Result<(), R>, obs: Ghost<applied::Observation>,
)
    where F: Fn(&order::Pending<B, W, M>) -> applied::Opening<'_>, E: Fn(&Receipt, &Receipt) -> bool,
    requires order::ordered(old(q)@), obs@.describes(old(q)@, inspect, same),
    ensures order::ordered(final(q)@),
{
    let ghost pending = q@;
    let ghost n = receipts@.len() as int;
    let ghost accept = obs@.accepts(pending, receipts@, through, applied, folded, before, after);
    let install = move || -> (r: Result<(), R>)
        requires accept,
        ensures r == rebase,
    { rebase };
    let result = applied::commit(q, receipts, through, applied, folded, before, after, inspect, same, install, obs);
    assert(result.is_ok() == (accept && rebase.is_ok()));
    assert(result matches Err(applied::Failure::Install(error)) ==> rebase == Err(error));
    assert((result == Err(applied::Failure::Predecessor)) ==
        (applied::ready(pending, n, through, applied, folded) &&
            exists|i: int| #[trigger] obs@.stale_at(pending, receipts@, before, i)));
    let Ok(released) = result else {
        assert(q@ == pending);
        return;
    };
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
