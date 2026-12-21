//! The observation here is one bit per attempted restore. A rejection
//! leaves the history unchanged. Every projected name, link and signed
//! microsecond is in the input language of RestoreLink::follows. No
//! assumption is made that an external issuer can sign every such link.

use crate::chain::{Named, accepts, available, ordered, prior, represents, survives};
use crate::coord::Version;
use crate::interval::{RestoreLink, UndoneSpan};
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

/// Any two accepted histories leaving the same production stack, latest
/// marker and instant give the same trace for every continuation.
proof fn checkpoint(stack: Seq<UndoneSpan>, a: Seq<Named>, b: Seq<Named>, future: Seq<Named>)
    requires
        crate::chain::represents(stack, a),
        crate::chain::represents(stack, b),
        name(crate::chain::links(a)) == name(crate::chain::links(b)),
        clock(crate::chain::links(a)) == clock(crate::chain::links(b)),
    ensures replies(crate::chain::links(a), future) == replies(crate::chain::links(b), future),
{
    let x = crate::chain::links(a);
    let y = crate::chain::links(b);
    assert forall|p: u64| #[trigger] available(x, p) == available(y, p) by {
        assert(crate::chain::survives(stack, p) == available(x, p));
    }
    suffix(x, y, future);
}

/// A nonempty mask is determined from right to left. Start immediately
/// after the last hidden position and go back to the last surviving cap.
proof fn boundary(s: Seq<UndoneSpan>, head: Option<RestoreLink>)
    requires ordered(s, head), s.len() > 0,
    ensures
        ordered(s.drop_last(), head),
        s.last().cap + 1 < s.last().marker,
        survives(s, s.last().cap),
        forall|p: u64| #[trigger] survives(s, p) == (
            if p <= s.last().cap { survives(s.drop_last(), p) } else { p >= s.last().marker }
        ),
        forall|p: u64| p > s.last().cap ==> #[trigger] survives(s.drop_last(), p),
{
    let earlier = s.drop_last();
    let last = s.last();
    assert(s[s.len() - 1] == last);
    assert forall|i: int| 0 <= i < earlier.len() implies {
        &&& (#[trigger] earlier[i]).cap + 1 < earlier[i].marker
        &&& earlier[i].marker <= last.cap
    } by {
        assert(earlier[i] == s[i]);
    }
    assert forall|i: int, j: int| 0 <= i < j < earlier.len()
        implies (#[trigger] earlier[i]).marker <= (#[trigger] earlier[j]).cap by {
        assert(earlier[i] == s[i] && earlier[j] == s[j]);
    }
    assert forall|p: u64| #[trigger] survives(s, p) == (
        if p <= last.cap { survives(earlier, p) } else { p >= last.marker }
    ) by {
        if survives(s, p) {
            assert forall|i: int| 0 <= i < earlier.len()
                implies !((#[trigger] earlier[i]).cap < p < earlier[i].marker) by {
                assert(earlier[i] == s[i]);
            }
        } else {
            let i = choose|i: int| 0 <= i < s.len() && (#[trigger] s[i]).cap < p < s[i].marker;
            if i < earlier.len() { assert(earlier[i] == s[i]); }
        }
    }
    assert(survives(earlier, last.cap));
}

proof fn canonical_stack(
    a: Seq<UndoneSpan>, b: Seq<UndoneSpan>, x: Option<RestoreLink>, y: Option<RestoreLink>,
)
    requires
        ordered(a, x), ordered(b, y),
        forall|p: u64| #[trigger] survives(a, p) == survives(b, p),
    ensures a == b,
    decreases a.len(),
{
    if a.len() > 0 {
        boundary(a, x);
        let last = a.last();
        let p = (last.marker - 1) as u64;
        assert(!survives(a, p));
        assert(!survives(b, p));
        assert(b.len() > 0);
        boundary(b, y);
        let other = b.last();
        let q = (other.marker - 1) as u64;
        assert(!survives(b, q));
        assert(!survives(a, q));
        assert(last.marker == other.marker);
        assert(survives(a, other.cap));
        assert(survives(b, last.cap));
        assert(last == other);
        assert forall|v: u64| #[trigger] survives(a.drop_last(), v) == survives(b.drop_last(), v) by {
            assert(survives(a, v) == survives(b, v));
        }
        canonical_stack(a.drop_last(), b.drop_last(), x, y);
        assert(a =~= a.drop_last().push(last));
        assert(b =~= b.drop_last().push(other));
    } else if b.len() > 0 {
        boundary(b, y);
        let q = (b.last().marker - 1) as u64;
        assert(!survives(b, q));
        assert(survives(a, q));
    } else {
        assert(a =~= b);
    }
}

/// Away from the all-refusal class the computed vector itself is
/// canonical. Neither empty intervals nor subsumed entries survive.
proof fn exact_stack(a: Seq<Named>, b: Seq<Named>, x: Seq<UndoneSpan>, y: Seq<UndoneSpan>)
    requires represents(x, a), represents(y, b), !terminal(crate::chain::links(a)),
    ensures ({
        let h = crate::chain::links(a);
        let k = crate::chain::links(b);
        (forall|w: Seq<Named>| #[trigger] replies(h, w) == replies(k, w))
            <==> (x == y && name(h) == name(k) && clock(h) == clock(k))
    }),
{
    let h = crate::chain::links(a);
    let k = crate::chain::links(b);
    exact_state(h, k);
    if same(h, k) {
        assert forall|p: u64| #[trigger] survives(x, p) == survives(y, p) by {
            assert(available(h, p) == available(k, p));
        }
        canonical_stack(x, y, prior(h), prior(k));
    } else if x == y && name(h) == name(k) && clock(h) == clock(k) {
        assert forall|w: Seq<Named>| #[trigger] replies(h, w) == replies(k, w) by {
            checkpoint(x, a, b, w);
        }
    }
}

}
