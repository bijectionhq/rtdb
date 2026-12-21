#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_history;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod coord;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/history/src/basis/interval.rs"]
mod interval;

pub mod basis {
    pub use super::interval::{RestoreLink, UndoneSpan};
}

#[path = "../../../rust/crates/fold-persisted/src/history/restore/chain.rs"]
mod chain;

mod admission;

use interval::{RestoreLink, RestoreMark, UndoneSpan, clear, covers, wins};
use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

spec fn spans(rows: Seq<RestoreLink>) -> Seq<UndoneSpan> {
    rows.map_values(|link: RestoreLink| UndoneSpan { cap: link.cap.0, marker: link.marker.0 })
}

fn local(links: &[RestoreLink], position: u64) -> (out: Option<&RestoreLink>)
    ensures
        out is None <==> clear(spans(links@), position, 0),
        forall|i: int| #[trigger] wins(spans(links@), position, i) ==> out == Some(&links@[i]),
{
    let project = |link: &RestoreLink| -> (span: UndoneSpan)
        ensures span == (UndoneSpan { cap: link.cap.0, marker: link.marker.0 }),
    {
        link.span()
    };
    UndoneSpan::newest(links, position, project, Ghost(spans(links@)))
}

/// An arbitrary eviction boundary. Neither selection nor the reported
/// cap time can observe where full records gave way to compact links.
fn split<'a>(
    evicted: &'a [RestoreLink], kept: &'a [RestoreLink], position: u64,
) -> (out: Option<&'a RestoreLink>)
    ensures
        out is None <==> clear(spans(evicted@ + kept@), position, 0),
        forall|i: int| #[trigger] wins(spans(evicted@ + kept@), position, i)
            ==> out == Some(&(evicted@ + kept@)[i]),
{
    let ghost a = spans(evicted@);
    let ghost b = spans(kept@);
    let ghost full = spans(evicted@ + kept@);
    assert(full =~= a + b);
    assert(clear(full, position, 0) <==> clear(a, position, 0) && clear(b, position, 0)) by {
        if clear(full, position, 0) {
            assert forall|i: int| 0 <= i < a.len() implies !covers(#[trigger] a[i], position) by {
                assert(full[i] == a[i]);
            }
            assert forall|i: int| 0 <= i < b.len() implies !covers(#[trigger] b[i], position) by {
                assert(full[a.len() + i] == b[i]);
            }
        } else {
            let i = choose|i: int| 0 <= i < full.len() && covers(#[trigger] full[i], position);
            if i < a.len() {
                assert(full[i] == a[i]);
            } else {
                assert(full[i] == b[i - a.len()]);
            }
        }
    }
    let recent = local(kept, position);
    let winner = match recent {
        Some(_) => recent,
        None => local(evicted, position),
    };
    assert forall|i: int| #[trigger] wins(full, position, i)
        implies winner == Some(&(evicted@ + kept@)[i]) by {
        if i < a.len() {
            assert(full[i] == a[i]);
            assert forall|j: int| i < j < a.len() implies !covers(#[trigger] a[j], position) by {
                assert(full[j] == a[j]);
            }
            assert forall|j: int| 0 <= j < b.len() implies !covers(#[trigger] b[j], position) by {
                assert(full[a.len() + j] == b[j]);
            }
            assert(wins(a, position, i));
        } else {
            let j = i - a.len();
            assert(b[j] == full[i]);
            assert forall|k: int| j < k < b.len() implies !covers(#[trigger] b[k], position) by {
                assert(full[a.len() + k] == b[k]);
            }
            assert(wins(b, position, j));
        }
    }
    winner
}

/// Descendant inheritance adds occupancy masks but cannot conceal any
/// decision recorded above every inherited marker.
fn masked(
    evicted: &[RestoreLink], kept: &[RestoreLink], inherited: &[UndoneSpan], position: u64,
) -> (out: bool)
    ensures
        out == (!clear(spans(evicted@ + kept@), position, 0) || !clear(inherited@, position, 0)),
        (forall|i: int| 0 <= i < inherited@.len() ==> (#[trigger] inherited@[i]).marker <= position)
            ==> out == !clear(spans(evicted@ + kept@), position, 0),
{
    let project = |span: &UndoneSpan| -> (out: UndoneSpan)
        ensures out == *span,
    {
        *span
    };
    split(evicted, kept, position).is_some()
        || UndoneSpan::newest(inherited, position, project, Ghost(inherited@)).is_some()
}

fn projected_time(mark: RestoreMark, commit: Option<Timestamp>) {
    let saved = mark.link(commit);
    let opened = saved.mark();
    let again = opened.link(commit);
    let encoded = opened.cap_time_micros();
    let first = mark.span();
    let second = saved.span();
    let third = opened.span();
    assert(first == second && second == third);
    assert(saved == again);
    assert(saved.cap_time == match encoded { Some(t) => Some(Timestamp(t)), None => None });
    assert(opened == mark <==> mark.position > 0 || mark.cap.0 == i64::MIN);
}

/// Membership determines both endpoints of every nonempty open
/// interval. Empty intervals all have the same membership observations.
proof fn exact_span(a: UndoneSpan, b: UndoneSpan)
    requires a.cap < a.marker, b.cap < b.marker,
    ensures
        (forall|p: u64| #[trigger] covers(a, p) == covers(b, p)) <==>
        (a == b || (a.cap + 1 == a.marker && b.cap + 1 == b.marker)),
{
    if forall|p: u64| #[trigger] covers(a, p) == covers(b, p) {
        assert(covers(a, (a.cap + 1) as u64) == covers(b, (a.cap + 1) as u64));
        assert(covers(a, (b.cap + 1) as u64) == covers(b, (b.cap + 1) as u64));
        assert(covers(a, (a.marker - 1) as u64) == covers(b, (a.marker - 1) as u64));
        assert(covers(a, (b.marker - 1) as u64) == covers(b, (b.marker - 1) as u64));
    }
}

/// A marker immediately after the cap masks no receipt. Deleting it
/// nevertheless changes whether the next named predecessor is admitted.
fn adjacent_marker(position: u64) {
    let first = RestoreMark { position: 0, cap: Timestamp(i64::MIN), at: 1 }.link(Some(Timestamp(10)));
    let second = RestoreMark { position: 1, cap: Timestamp(10), at: 2 }.link(Some(Timestamp(20)));
    let third = RestoreMark { position: 2, cap: Timestamp(20), at: 3 }.link(Some(Timestamp(30)));
    let starts = first.follows(None, None);
    let extends = second.follows(Some(first), Some(1));
    let intact = third.follows(Some(second), Some(2));
    let omitted = third.follows(Some(first), Some(2));
    let before = first.span().contains(position);
    let after = second.span().contains(position);
    assert(!before && !after);
    assert(starts && extends && intact && !omitted);
}

/// Each advance jumps only over positions removed by this restore.
/// Because markers grow, it cannot jump back into any older interval.
fn first_surviving(rows: &[UndoneSpan], asked: u64) -> (out: u64)
    requires forall|i: int, j: int| 0 <= i < j < rows@.len()
        ==> (#[trigger] rows@[i]).marker <= (#[trigger] rows@[j]).marker,
    ensures
        asked <= out && clear(rows@, out, 0),
        forall|p: u64| asked <= p < out ==> !clear(rows@, p, 0),
{
    let mut at = asked;
    let mut i = 0;
    while i < rows.len()
        invariant
            i <= rows.len(),
            asked <= at,
            forall|k: int, j: int| 0 <= k < j < rows@.len()
                ==> (#[trigger] rows@[k]).marker <= (#[trigger] rows@[j]).marker,
            forall|k: int| 0 <= k < i ==> !covers(#[trigger] rows@[k], at),
            forall|p: u64| asked <= p < at ==> !clear(rows@, p, 0),
        decreases rows.len() - i,
    {
        let next = rows[i].advance(at);
        assert forall|k: int| 0 <= k <= i implies !covers(#[trigger] rows@[k], next) by {
            if k < i && next != at {
                assert(rows@[k].marker <= rows@[i as int].marker);
            }
        }
        assert forall|p: u64| asked <= p < next implies !clear(rows@, p, 0) by {
            if p >= at { assert(covers(rows@[i as int], p)); }
        }
        at = next;
        i += 1;
    }
    at
}

/// An older, nested interval is invisible to receipt membership once
/// subsumed. A reader returning a marker must select the newer one.
fn nested_intervals(position: u64) {
    let a = RestoreMark { position: 1, cap: Timestamp(10), at: 4 }.link(Some(Timestamp(20)));
    let b = RestoreMark { position: 0, cap: Timestamp(i64::MIN), at: 6 }.link(Some(Timestamp(30)));
    let accepted = b.follows(Some(a), Some(4));
    let older = [a];
    let newer = [b];
    let order = [a.span(), b.span()];
    let winner = split(&older, &newer, 2);
    let at = first_surviving(&order, 2);
    assert(accepted && !covers(order@[0], b.cap.0));
    assert(wins(spans(older@ + newer@), 2, 1));
    assert(winner == Some(&b));
    assert(!covers(order@[1], at) && clear(order@, 6, 0));
    assert(at == 6);
    assert(covers(order@[0], position) ==> covers(order@[1], position));
}

/// Replay the admission judgment over all previous links and compare it
/// to the stack validator on the exact same history after insertion. An
/// arbitrary number of older links may have been evicted at this point.
fn install(
    before: &[chain::Named], pair: chain::Named, compact: &[chain::Named], full: &[chain::Named],
) -> (ok: bool)
    requires
        chain::legal(before@),
        compact@ + full@ == before@.push(pair),
        full@.len() <= 64 && (compact@.len() == 0 || full@.len() == 64),
    ensures ok == chain::accepts(chain::links(before@), pair.0, pair.1),
{
    reveal(chain::legal);
    let ghost rows = chain::links(before@);
    let ghost positions = spans(rows);
    let project = |e: &chain::Named| -> (span: UndoneSpan)
        ensures span == (UndoneSpan { cap: e.1.cap.0, marker: e.1.marker.0 }),
    {
        e.1.span()
    };
    let covering = UndoneSpan::newest(before, pair.1.cap.0, project, Ghost(positions));
    let prior = match before.last() {
        Some(e) => Some(e.1),
        None => None,
    };
    let online = covering.is_none() && pair.1.follows(prior, pair.0);
    assert(chain::available(rows, pair.1.cap.0) <==> clear(positions, pair.1.cap.0, 0)) by {
        if chain::available(rows, pair.1.cap.0) {
            assert forall|i: int| 0 <= i < positions.len()
                implies !covers(#[trigger] positions[i], pair.1.cap.0) by {
                assert(positions[i].cap == rows[i].cap.0);
            }
        } else {
            let i = choose|i: int| 0 <= i < rows.len()
                && (#[trigger] rows[i]).cap.0 < pair.1.cap.0 < rows[i].marker.0;
            assert(covers(positions[i], pair.1.cap.0));
        }
    }
    assert(online == chain::accepts(rows, pair.0, pair.1));
    let id = |e: &chain::Named| -> (out: chain::Named)
        ensures out == *e,
    {
        *e
    };
    let reopened = chain::valid(compact, full, id, id, Ghost(compact@), Ghost(full@));
    let ghost all = before@.push(pair);
    assert(all.take(before@.len() as int) =~= before@);
    if online {
        assert forall|i: int| 0 <= i < all.len() implies
            chain::accepts(chain::links(all.take(i)), (#[trigger] all[i]).0, all[i].1) by {
            if i < before@.len() {
                assert(all[i] == before@[i]);
                assert(all.take(i) =~= before@.take(i));
            }
        }
    } else {
        assert(all[before@.len() as int] == pair);
    }
    assert(online == reopened);
    reopened
}

/// A compact record cannot contain a time that the live restore loses
/// when it forms a feed marker. This law applies even to malformed input.
fn cap_round_trip(prior: Option<RestoreLink>, named: Option<u64>, stored: RestoreLink) {
    let opened = stored.mark();
    let live = opened.link(stored.marker_commit);
    let allowed = stored.follows(prior, named);
    let inserted = live.follows(prior, named);
    assert(live.canonical());
    assert(stored.canonical() <==> live == stored);
    assert(allowed <==> inserted && live == stored);
    let reported = opened.cap_time_micros();
    assert(allowed ==> stored.cap_time == match reported { Some(t) => Some(Timestamp(t)), None => None });
}

/// A compact record with a timed genesis could move a time query past
/// the first restore while a feed would report no cap time at all.
fn impossible_genesis() {
    let mark = RestoreMark { position: 0, cap: Timestamp(10), at: 4 };
    let saved = mark.link(Some(Timestamp(20)));
    let altered = RestoreLink { cap_time: Some(Timestamp(10)), ..saved };
    let writer = saved.follows(None, None);
    let reopened = altered.follows(None, None);
    let reported = altered.mark().cap_time_micros();
    assert(writer && !reopened);
    assert(reported is None && altered.cap_time is Some);
    assert(5 <= altered.cap_time.unwrap().0 && saved.cap_time is None);
}

}

fn main() {}
