//! Interrupt a sequence of restores between each durable record and the
//! head's evidence of it. The writer settles the head before every append.

use crate::chain::{Named, accepts, available, legal, links};
use crate::interval::{RestoreLink, RestoreMark, clear, covers};
use crate::marks::{self, frontier, history, ordered, projected_mark, span};
use crate::restore_debt::{RestoreDebt, restore_debt};
use vstd::prelude::*;

verus! {

/// One authenticated restore and the physical slot of its record.
#[derive(Clone, Copy)]
pub(super) struct Row { pub(super) named: Option<u64>, pub(super) link: RestoreLink, pub(super) slot: u64 }

pub(super) struct Held { pub(super) prior: Vec<RestoreMark>, pub(super) last: RestoreLink, pub(super) slot: u64 }

pub(super) open spec fn named(rows: Seq<Row>) -> Seq<Named> {
    rows.map_values(|r: Row| (r.named, r.link))
}

/// What the log can hold: every restore admitted against all earlier ones.
pub(super) open spec fn recorded(rows: Seq<Row>) -> bool {
    &&& legal(named(rows))
    &&& forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i]).slot > 0
    &&& forall|i: int| 0 < i < rows.len() ==> rows[i - 1].slot < (#[trigger] rows[i]).slot
}

pub(super) open spec fn hidden(rows: Seq<Row>, p: u64) -> bool {
    exists|j: int| 0 <= j < rows.len() && (#[trigger] rows[j]).link.cap.0 < p < rows[j].link.marker.0
}

/// The head names the newest of these restores and hides every version any of them undid.
pub(super) open spec fn shows(head: Option<Held>, rows: Seq<Row>) -> bool {
    match head {
        None => rows.len() == 0,
        Some(h) => {
            &&& rows.len() > 0
            &&& h.last == rows.last().link
            &&& h.slot == rows.last().slot
            &&& h.last.canonical() && h.last.cap.0 < h.last.marker.0
            &&& ordered(h.prior@) && frontier(h.prior@) <= h.last.cap.0
            &&& forall|p: u64| #[trigger] hidden(rows, p)
                <==> covers(span(projected_mark(h.last)), p) || !clear(history(h.prior@), p, 0)
        },
    }
}

spec fn full(head: Option<Held>) -> Seq<RestoreMark> {
    match head { Some(h) => h.prior@.push(projected_mark(h.last)), None => Seq::empty() }
}

pub(super) open spec fn behind(head: Option<Held>, rows: Seq<Row>) -> bool {
    shows(head, rows) || rows.len() > 0 && shows(head, rows.drop_last())
}

pub(super) proof fn newest(rows: Seq<Row>)
    requires recorded(rows), rows.len() > 0,
    ensures
        recorded(rows.drop_last()),
        accepts(links(named(rows.drop_last())), rows.last().named, rows.last().link),
        rows.len() == 1 ==> rows.last().named is None,
        rows.len() > 1 ==> rows.last().named == Some(rows.drop_last().last().link.marker.0)
            && rows.drop_last().last().link.marker.0 < rows.last().link.marker.0
            && rows.drop_last().last().slot < rows.last().slot,
{
    reveal(legal);
    let old = rows.drop_last();
    let n = old.len() as int;
    assert(named(rows).take(n) =~= named(old));
    assert(named(rows)[n] == (rows.last().named, rows.last().link));
    assert forall|i: int| 0 <= i < n implies
        accepts(links(named(old).take(i)), (#[trigger] named(old)[i]).0, named(old)[i].1) by {
        assert(named(old).take(i) =~= named(rows).take(i));
        assert(named(old)[i] == named(rows)[i]);
    }
    assert forall|i: int| 0 <= i < n implies (#[trigger] old[i]).slot > 0 by { assert(old[i] == rows[i]); }
    assert forall|i: int| 0 < i < n implies old[i - 1].slot < (#[trigger] old[i]).slot by {
        assert(old[i] == rows[i] && old[i - 1] == rows[i - 1]);
    }
    if n > 0 {
        assert(links(named(old)).last() == old.last().link);
        assert(rows[n - 1] == old.last());
        assert(rows[n - 1].slot < rows[n].slot);
    }
}

/// The marks a head holds, its newest included, hide exactly what the log undid.
proof fn flattened(head: Option<Held>, rows: Seq<Row>, p: u64)
    requires shows(head, rows),
    ensures hidden(rows, p) == !clear(history(full(head)), p, 0),
{
    if head is Some {
        let h = head.unwrap();
        let all = history(full(head));
        let n = h.prior@.len() as int;
        assert(all[n] == span(projected_mark(h.last)));
        assert forall|i: int| 0 <= i < n implies all[i] == #[trigger] history(h.prior@)[i] by {
            assert(full(head)[i] == h.prior@[i]);
        }
        if clear(all, p, 0) {
            assert forall|i: int| 0 <= i < n implies !covers(#[trigger] history(h.prior@)[i], p) by {
                assert(!covers(all[i], p));
            }
        } else {
            let i = choose|i: int| 0 <= i < all.len() && covers(#[trigger] all[i], p);
            if i < n { assert(covers(history(h.prior@)[i], p)); }
        }
    }
}

/// Dropped marks lie inside the interval of the restore that dropped them.
proof fn joined(old: Seq<Row>, row: Row, before: Seq<RestoreMark>, prior: Seq<RestoreMark>, p: u64)
    requires
        hidden(old, p) == !clear(history(before), p, 0),
        marks::retained(before, row.link.cap.0, prior),
        forall|i: int| 0 <= i < before.len() ==> (#[trigger] before[i]).at <= row.link.marker.0,
    ensures
        hidden(old.push(row), p) <==> covers(span(projected_mark(row.link)), p) || !clear(history(prior), p, 0),
{
    let rows = old.push(row);
    assert(rows[old.len() as int] == row);
    if hidden(rows, p) && !covers(span(projected_mark(row.link)), p) {
        let j = choose|j: int| 0 <= j < rows.len()
            && (#[trigger] rows[j]).link.cap.0 < p < rows[j].link.marker.0;
        assert(j < old.len() && old[j] == rows[j]);
        let i = choose|i: int| 0 <= i < history(before).len() && covers(#[trigger] history(before)[i], p);
        assert(history(before)[i] == span(before[i]));
        assert(i < prior.len());
        assert(prior[i] == before[i]);
        assert(covers(history(prior)[i], p));
    }
    if !clear(history(prior), p, 0) {
        let i = choose|i: int| 0 <= i < history(prior).len() && covers(#[trigger] history(prior)[i], p);
        assert(prior[i] == before[i]);
        assert(covers(history(before)[i], p));
        let j = choose|j: int| 0 <= j < old.len()
            && (#[trigger] old[j]).link.cap.0 < p < old[j].link.marker.0;
        assert(rows[j] == old[j]);
    }
}

proof fn unhidden(old: Seq<Row>, row: Row)
    requires available(links(named(old)), row.link.cap.0),
    ensures !hidden(old, row.link.cap.0),
{
    if hidden(old, row.link.cap.0) {
        let j = choose|j: int| 0 <= j < old.len()
            && (#[trigger] old[j]).link.cap.0 < row.link.cap.0 < old[j].link.marker.0;
        assert(links(named(old))[j] == old[j].link);
    }
}

proof fn bounded(marks: Seq<RestoreMark>, limit: u64)
    requires ordered(marks), frontier(marks) <= limit,
    ensures forall|i: int| 0 <= i < marks.len() ==> (#[trigger] marks[i]).at <= limit,
{
    assert forall|i: int| 0 <= i < marks.len() implies (#[trigger] marks[i]).at <= limit by {
        if i < marks.len() - 1 { assert(marks[i].at <= marks[marks.len() - 1].position); }
    }
}

/// Publish the one missing restore. The production head history always admits it.
pub(super) fn publish(head: Option<Held>, Ghost(rows): Ghost<Seq<Row>>, row: Row) -> (out: Option<Held>)
    requires recorded(rows), rows.len() > 0, row == rows.last(), shows(head, rows.drop_last()),
    ensures shows(out, rows),
{
    let ghost old = rows.drop_last();
    let ghost before = full(head);
    proof {
        newest(rows);
        assert(old.push(row) =~= rows);
        unhidden(old, row);
        flattened(head, old, row.link.cap.0);
        if head is Some {
            marks::extend(head.unwrap().prior@, projected_mark(head.unwrap().last));
            bounded(before, row.link.marker.0);
        }
        assert(accepts(links(named(old)), row.named, row.link));
        if old.len() > 0 { assert(links(named(old)).last() == old.last().link); }
        assert(marks::retained(Seq::<RestoreMark>::empty(), row.link.cap.0, Seq::empty())) by {
            assert(Seq::<RestoreMark>::empty().take(0) =~= Seq::empty());
        }
    }
    let held = match head { Some(h) => Some((h.prior, h.last, h.slot)), None => None };
    let kept = marks::advance(held, row.named, row.link, row.slot);
    assert(kept is Some);
    let prior = kept.unwrap();
    proof {
        assert(prior@.len() == 0 ==> prior@ =~= Seq::empty());
        assert(marks::retained(before, row.link.cap.0, prior@));
        assert forall|p: u64| #[trigger] hidden(rows, p)
            <==> covers(span(projected_mark(row.link)), p) || !clear(history(prior@), p, 0) by {
            flattened(head, old, p);
            joined(old, row, before, prior@, p);
        }
    }
    Some(Held { prior, last: row.link, slot: row.slot })
}

/// What a writer does when it starts, and when it resumes after a failed write.
fn settle(head: Option<Held>, rows: &Vec<Row>) -> (out: Option<Held>)
    requires recorded(rows@), behind(head, rows@),
    ensures shows(out, rows@),
{
    hide(recorded);
    let held = match &head { Some(h) => Some(h.last.marker.0), None => None };
    let folded = match rows.last() { Some(row) => Some((row.named, row.link.marker.0)), None => None };
    proof { if rows@.len() > 0 { newest(rows@); } }
    match restore_debt(held, folded) {
        RestoreDebt::Settled => head,
        RestoreDebt::Newest => publish(head, Ghost(rows@), rows[rows.len() - 1]),
        RestoreDebt::Diverged => { proof { assert(false); } head }
    }
}

/// Each fate says whether the writer lived to publish that restore. Its
/// replacement settles before it appends the next one.
fn survive(log: &[Row], fates: &[bool]) -> (out: Option<Held>)
    requires recorded(log@), fates@.len() == log@.len(),
    ensures shows(out, log@),
{
    hide(shows);
    hide(recorded);
    let mut head = None;
    let mut rows: Vec<Row> = Vec::new();
    let mut i = 0;
    proof { reveal(legal); reveal(shows); reveal(recorded); assert(log@.take(0) =~= Seq::empty()); }
    while i < log.len()
        invariant
            recorded(log@), fates@.len() == log@.len(), i <= log@.len(),
            rows@ == log@.take(i as int), recorded(rows@), behind(head, rows@),
        decreases log.len() - i,
    {
        head = settle(head, &rows);
        let ghost before = rows@;
        rows.push(log[i]);
        proof {
            assert(rows@ =~= log@.take(i + 1));
            assert(rows@.drop_last() =~= before);
            upto(log@, i + 1);
        }
        if fates[i] { head = publish(head, Ghost(rows@), log[i]); }
        i += 1;
    }
    proof { assert(log@.take(i as int) =~= log@); }
    settle(head, &rows)
}

pub(super) proof fn upto(rows: Seq<Row>, n: int)
    requires recorded(rows), 0 <= n <= rows.len(),
    ensures recorded(rows.take(n)),
    decreases rows.len() - n,
{
    if n < rows.len() {
        upto(rows, n + 1);
        newest(rows.take(n + 1));
        assert(rows.take(n + 1).drop_last() =~= rows.take(n));
    } else {
        assert(rows.take(n) =~= rows);
    }
}

/// Without settlement the next restore names a marker the head never held.
/// Its evidence is refused, and so is that of every later restore.
fn unsettled(head: Option<Held>, Ghost(rows): Ghost<Seq<Row>>, next: Row)
    requires
        recorded(rows.push(next)), rows.len() > 0, shows(head, rows.drop_last()),
{
    proof {
        let all = rows.push(next);
        newest(all);
        assert(all.drop_last() =~= rows);
        newest(rows);
        if head is Some { marks::extend(head.unwrap().prior@, projected_mark(head.unwrap().last)); }
    }
    let held = match head { Some(h) => Some((h.prior, h.last, h.slot)), None => None };
    let refused = marks::advance(held, next.named, next.link, next.slot);
    assert(refused is None);
}

/// A version is refused at the head exactly when some restore of the log undid it.
pub(super) fn query(head: &Held, Ghost(rows): Ghost<Seq<Row>>, position: u64) -> (out: Option<RestoreMark>)
    requires shows(Some(*head), rows),
    ensures out is Some <==> hidden(rows, position),
{
    marks::undone(&head.prior, head.last.mark(), position)
}

} // verus!
