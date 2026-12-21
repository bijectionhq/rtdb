//! The observation here is one bit per attempted restore. A rejection
//! leaves the history unchanged. Every projected name, link and signed
//! microsecond is in the input language of RestoreLink::follows. No
//! assumption is made that an external issuer can sign every such link.

use crate::chain::{Named, accepts, available, prior};
use crate::coord::Version;
use crate::interval::RestoreLink;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

type History = Seq<RestoreLink>;

spec fn name(rows: History) -> Option<u64> {
    match prior(rows) { None => None, Some(last) => Some(last.marker.0) }
}

spec fn clock(rows: History) -> Option<Timestamp> {
    match prior(rows) { None => None, Some(last) => last.marker_commit }
}

spec fn terminal(rows: History) -> bool {
    name(rows) == Some(u64::MAX) ||
        (name(rows) is Some && (clock(rows) is None || clock(rows) == Some(Timestamp(i64::MAX))))
}

spec fn same(rows: History, other: History) -> bool {
    ||| terminal(rows) && terminal(other)
    ||| {
        &&& name(rows) == name(other)
        &&& clock(rows) == clock(other)
        &&& forall|p: u64| #[trigger] available(rows, p) == available(other, p)
    }
}

spec fn attempt(rows: History, edge: Named) -> bool {
    accepts(rows, edge.0, edge.1)
}

spec fn step(rows: History, edge: Named) -> History {
    if attempt(rows, edge) { rows.push(edge.1) } else { rows }
}

spec fn replies(rows: History, future: Seq<Named>) -> Seq<bool>
    decreases future.len(),
{
    if future.len() == 0 { Seq::empty() } else {
        seq![attempt(rows, future[0])] + replies(step(rows, future[0]), future.drop_first())
    }
}

/// A single attempt can read any one bit of the nonterminal state. At
/// the largest version all masks are clear, so it needs no witness.
spec fn probe(rows: History, p: u64, time: i64) -> Named {
    (name(rows), RestoreLink {
        cap: Version(p), cap_time: None, marker: Version(u64::MAX),
        marker_commit: Some(Timestamp(time)),
    })
}

proof fn observe(rows: History, p: u64, time: i64)
    requires !terminal(rows), p < u64::MAX,
    ensures
        attempt(rows, probe(rows, p, i64::MAX)) == available(rows, p),
        attempt(rows, probe(rows, 0, time)) == (clock(rows) matches Some(t) ==> t.0 < time),
{
    assert(available(rows, 0));
}

proof fn distinguish(a: History, b: History)
    requires forall|edge: Named| #[trigger] attempt(a, edge) == attempt(b, edge),
    ensures same(a, b),
{
    if !terminal(a) {
        observe(a, 0, i64::MAX);
        assert(attempt(b, probe(a, 0, i64::MAX)));
        assert(name(a) == name(b) && !terminal(b));
        if let Some(t) = clock(a) {
            let other = clock(b).unwrap();
            observe(a, 0, t.0);
            observe(b, 0, t.0);
            observe(a, 0, other.0);
            observe(b, 0, other.0);
            assert(attempt(a, probe(a, 0, t.0)) == attempt(b, probe(a, 0, t.0)));
            assert(attempt(a, probe(b, 0, other.0)) == attempt(b, probe(b, 0, other.0)));
        }
        assert(clock(a) == clock(b));
        assert forall|p: u64| #[trigger] available(a, p) == available(b, p) by {
            if p < u64::MAX {
                observe(a, p, i64::MAX);
                observe(b, p, i64::MAX);
                assert(attempt(a, probe(a, p, i64::MAX)) == attempt(b, probe(a, p, i64::MAX)));
            }
        }
    } else if !terminal(b) {
        observe(b, 0, i64::MAX);
        assert(attempt(a, probe(b, 0, i64::MAX)));
    }
}

proof fn added(rows: History, edge: RestoreLink, p: u64)
    ensures available(rows.push(edge), p) == (available(rows, p) && !(edge.cap.0 < p < edge.marker.0)),
{
    let out = rows.push(edge);
    if available(out, p) {
        assert(out[rows.len() as int] == edge);
        assert forall|i: int| 0 <= i < rows.len()
            implies !((#[trigger] rows[i]).cap.0 < p < rows[i].marker.0) by {
            assert(out[i] == rows[i]);
        }
    } else if available(rows, p) {
        let i = choose|i: int| 0 <= i < out.len() && (#[trigger] out[i]).cap.0 < p < out[i].marker.0;
        if i < rows.len() { assert(out[i] == rows[i]); }
    }
}

proof fn congruent(a: History, b: History, edge: Named)
    requires same(a, b),
    ensures
        attempt(a, edge) == attempt(b, edge),
        same(step(a, edge), step(b, edge)),
{
    assert(attempt(a, edge) == attempt(b, edge));
    if attempt(a, edge) {
        assert(!terminal(a));
        assert forall|p: u64| #[trigger] available(a.push(edge.1), p) == available(b.push(edge.1), p) by {
            added(a, edge.1, p);
            added(b, edge.1, p);
        }
    }
}

proof fn suffix(a: History, b: History, future: Seq<Named>)
    requires same(a, b),
    ensures replies(a, future) == replies(b, future),
    decreases future.len(),
{
    if future.len() > 0 {
        congruent(a, b, future[0]);
        suffix(step(a, future[0]), step(b, future[0]), future.drop_first());
    }
}

/// Indistinguishability by all future attempts reduces to one-step
/// equivalence. Every terminal state has only rejecting continuations.
/// In a live state the latest name, its instant and the union of open
/// intervals are independently observable.
proof fn exact_state(a: History, b: History)
    ensures
        same(a, b) <==> (forall|future: Seq<Named>| #[trigger] replies(a, future) == replies(b, future)),
        !same(a, b) ==> (exists|edge: Named| #[trigger] attempt(a, edge) != attempt(b, edge)),
{
    if same(a, b) {
        assert forall|future: Seq<Named>| #[trigger] replies(a, future) == replies(b, future) by {
            suffix(a, b, future);
        }
    } else {
        if forall|edge: Named| #[trigger] attempt(a, edge) == attempt(b, edge) {
            distinguish(a, b);
        }
        let edge = choose|edge: Named| #[trigger] attempt(a, edge) != attempt(b, edge);
        let one = seq![edge];
        assert(replies(a, one)[0] == attempt(a, edge));
        assert(replies(b, one)[0] == attempt(b, edge));
    }
}

/// The production checkpoint stack and all accepted links give the same
/// trace for every continuation, including arbitrarily many refusals.
proof fn checkpoint(stack: History, history: Seq<Named>, future: Seq<Named>)
    requires crate::chain::represents(stack, history),
    ensures replies(stack, future) == replies(crate::chain::links(history), future),
{
    let rows = crate::chain::links(history);
    assert(same(stack, rows));
    suffix(stack, rows, future);
}

}
