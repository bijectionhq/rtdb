//! What follows for the tables of a node from `judged::staged_from`, the one contract of `db_writer::stage`.
//!
//! `staged_from` says which rows a record writes: one for each row effect, then those of its declarations and deadline
//! edits, then its receipt, all at the record's own position, and the time of its batch. Both nodes that fold a record
//! stage it through `stage_record`: the writer when it decides, a replay when it reads the entry back.
//!
//! - `equal_records_give_equal_rows`: two stagings of one record agree in every table.
//! - `a_staged_record_is_applied`: installing the staged rows is the step `applied_at` of `laws.rs`.
//! - `froze`: at a flush, the writer's tail held each row that the replaying node still has live through the cut.
//!
//! Contracts at the boundary, stated and not proved here:
//! - `staged_as`: `db_writer::stage` writes the rows that the record says. It fills Arrow buffers, which no proof reads. Its
//!   count of rows is decided by `RowStep`, and `transact/tests.rs::adopt_and_replay` compares two stagings.
//! - `puts`: `LiveIndex::with_writes` gives each table its rows (area `live_install`) and `LiveIndex::apply` the batch time.
//! - `lands_in`: a file record names one table and one cut (`TableCat::publish`). The node moves that table there, or it
//!   counts that much as flushed already, as one that opened from a root can. The rows of that table through the cut leave
//!   the live index on both. No other table moves. `marks_follow`
//!   concludes that a replaying node counts at least as much as flushed as the writer does.
use crate::coverage::Extent;
use crate::judged::{Name, Row, RowSaid, Said, of_table, said, shown, staged_as, staged_from, stamped};
use crate::laws::{Head, Table, Wrote, absorbed, applied_at, decided, grows, landed, left, moved, partly, seen, views};
use vstd::prelude::*;

verus! {

proof fn listed(all: Seq<RowSaid>, table: Name, at: nat)
    ensures
        of_table(all, table, at).len() > 0 <==> exists|i: int| 0 <= i < all.len() && (#[trigger] all[i]).table == table,
        forall|k: int| 0 <= k < of_table(all, table, at).len() ==>
            (#[trigger] of_table(all, table, at)[k]).at == at && of_table(all, table, at)[k].table == table,
    decreases all.len(),
{
    reveal(of_table);
    if all.len() > 0 {
        let before = all.drop_last();
        listed(before, table, at);
        assert forall|i: int| 0 <= i < before.len() implies #[trigger] before[i] == all[i] by {}
        if all.last().table == table {
            assert(all[all.len() - 1].table == table);
        } else if exists|i: int| 0 <= i < all.len() && (#[trigger] all[i]).table == table {
            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).table == table;
            assert(i < before.len());
            assert(before[i].table == table);
        }
        if of_table(before, table, at).len() > 0 {
            let i = choose|i: int| 0 <= i < before.len() && (#[trigger] before[i]).table == table;
            assert(all[i].table == table);
        }
    }
}

/// A table has a row of the record exactly where the record writes that table, and each such row is at the record's
/// position. The last row of the receipts table is the receipt, so no record is without a row.
pub proof fn rows_stand_at_their_record<W>(s: Said, rows: W, table: Name)
    requires staged_as(s, rows),
    ensures
        (shown(rows, table).len() > 0) == s.writes(table),
        forall|k: int| 0 <= k < shown(rows, table).len() ==> (#[trigger] shown(rows, table)[k]).at == s.at,
        s.writes(s.receipt.table),
        shown(rows, s.receipt.table).len() > 0,
        shown(rows, s.receipt.table).last().event == s.receipt.event,
{
    reveal(staged_as);
    reveal(of_table);
    assert(shown(rows, s.receipt.table) == s.rows(s.receipt.table));
    assert(shown(rows, table) == s.rows(table));
    listed(s.all(), table, s.at);
    let last = s.all().len() - 1;
    assert(s.all()[last].table == s.receipt.table);
}

/// Two stagings of one record agree in every table and in the batch time. The writer's rows and the rows of a replay are
/// such a pair, whichever node staged first.
pub proof fn equal_records_give_equal_rows<R, S, W, X>(left: R, right: S, a: W, b: X)
    requires staged_from(left, a), staged_from(right, b), said(left) == said(right),
    ensures
        stamped(a) == stamped(b),
        forall|table: Name| #[trigger] shown(a, table) == shown(b, table),
{
    reveal(staged_as);
    assert forall|table: Name| #[trigger] shown(a, table) == shown(b, table) by {
        assert(shown(a, table) == said(left).rows(table));
        assert(shown(b, table) == said(right).rows(table));
    }
}

/// Separating case. Rows that lack a table the record writes, or that carry another batch time, are not its rows.
pub proof fn a_row_left_out_is_not_staged<W>(s: Said, rows: W, table: Name)
    requires s.writes(table) && shown(rows, table).len() == 0 || stamped(rows).0 != s.at,
    ensures !staged_as(s, rows),
{
    if staged_as(s, rows) {
        rows_stand_at_their_record(s, rows, table);
        reveal(staged_as);
    }
}

pub open spec fn has_row_at(rows: Seq<Row>, p: nat) -> bool {
    exists|k: int| 0 <= k < rows.len() && (#[trigger] rows[k]).at == p
}

/// The live rows of a node after it installed `rows`. `names` gives each table its name.
pub open spec fn puts<W>(h: Head, next: Head, rows: W, names: Seq<Name>) -> bool {
    &&& next.times.flushed == h.times.flushed
    &&& forall|p: nat| #[trigger] next.times.live.contains(p) == (h.times.live.contains(p) || p == stamped(rows).0)
    &&& next.tables.len() == h.tables.len() && names.len() == h.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==> put_in(h.tables[i], #[trigger] next.tables[i], shown(rows, names[i]))
}

pub open spec fn put_in(t: Table, next: Table, rows: Seq<Row>) -> bool {
    &&& next.flushed == t.flushed
    &&& forall|p: nat| #[trigger] next.live.contains(p) == (t.live.contains(p) || has_row_at(rows, p))
}

/// What was written after the record: its batch time, and its position in each table that it writes.
pub open spec fn records(w: Wrote, then: Wrote, s: Said, names: Seq<Name>) -> bool {
    &&& forall|p: nat| #[trigger] then.times.contains(p) == (w.times.contains(p) || p == s.at)
    &&& then.tables.len() == w.tables.len() && names.len() == w.tables.len()
    &&& forall|i: int, p: nat| 0 <= i < w.tables.len() ==>
        #[trigger] then.tables[i].contains(p) == (w.tables[i].contains(p) || p == s.at && s.writes(names[i]))
}

/// The position of the record is new to every table and to the batch times.
pub open spec fn fresh(w: Wrote, at: nat) -> bool {
    &&& !w.times.contains(at)
    &&& forall|i: int| 0 <= i < w.tables.len() ==> !(#[trigger] w.tables[i]).contains(at)
}

pub open spec fn files_stay(h: Head, next: Head) -> bool {
    &&& next.times.held == h.times.held
    &&& forall|i: int| 0 <= i < h.tables.len() ==> (#[trigger] next.tables[i]).held == h.tables[i].held
}

proof fn at_the_record<W>(s: Said, rows: W, table: Name, p: nat)
    requires staged_as(s, rows),
    ensures has_row_at(shown(rows, table), p) == (p == s.at && s.writes(table)),
{
    rows_stand_at_their_record(s, rows, table);
    let r = shown(rows, table);
    if p == s.at && s.writes(table) {
        assert(r[0].at == p);
    }
}

/// `applied_at`, the step that `every_row_stays_live_or_stored` takes for a decision, is what staging and installing its
/// record do. So a row is written exactly where the record says, and it is live from then on.
pub proof fn a_staged_record_is_applied<W>(
    h: Head, next: Head, w: Wrote, then: Wrote, s: Said, rows: W, names: Seq<Name>,
)
    requires
        staged_as(s, rows), puts(h, next, rows, names), files_stay(h, next), records(w, then, s, names), fresh(w, s.at),
        w.tables.len() == h.tables.len(),
    ensures applied_at(h, next, w, then, s.at),
{
    assert(stamped(rows).0 == s.at) by { reveal(staged_as); }
    assert(grows(h.times, next.times, w.times, then.times, s.at));
    assert forall|i: int| 0 <= i < h.tables.len() implies
        grows(h.tables[i], #[trigger] next.tables[i], w.tables[i], then.tables[i], s.at) by {
        assert(put_in(h.tables[i], next.tables[i], shown(rows, names[i])));
        assert(!w.tables[i].contains(s.at));
        assert forall|p: nat| #[trigger] next.tables[i].live.contains(p)
            == (h.tables[i].live.contains(p) || (p == s.at && then.tables[i].contains(p))) by {
            at_the_record(s, rows, names[i], p);
            assert(then.tables[i].contains(p) == (w.tables[i].contains(p) || p == s.at && s.writes(names[i])));
        }
        assert forall|p: nat| #[trigger] then.tables[i].contains(p) implies w.tables[i].contains(p) || p == s.at by {}
    }
}

/// What one node does with a file record. `table` is the table that the record names, or none for the batch times.
/// `landing` is its head once that table moved its flushed position.
pub ghost struct Filed {
    pub table: Option<int>,
    pub cut: u64,
    pub landing: Head,
    pub times: Extent,
    pub tables: Seq<Extent>,
    pub leaving: Option<u64>,
}

/// One record as one node folds it.
pub ghost enum Folded<W> {
    Decision(Said, W),
    File(Filed),
    Other,
}

/// A record of another kind moves no live row and no flushed position.
pub open spec fn unmoved(h: Head, next: Head) -> bool {
    &&& still(h.times, next.times)
    &&& h.tables.len() == next.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==> still(h.tables[i], #[trigger] next.tables[i])
}

pub open spec fn still(t: Table, next: Table) -> bool {
    &&& next.flushed == t.flushed
    &&& next.live == t.live
}

pub open spec fn at_least(a: Option<u64>, b: Option<u64>) -> bool {
    a is Some ==> b is Some && a->0 <= b->0
}

/// Every live row of `u` is a live row of `t`, and `u` counts at least as much as flushed.
pub open spec fn has_all(t: Table, u: Table) -> bool {
    &&& at_least(t.flushed, u.flushed)
    &&& forall|p: nat| #[trigger] u.live.contains(p) ==> t.live.contains(p)
}

/// The live index of the writer has every live row of the replaying node. A node that replayed from the start has the
/// same ones. One that opened from a root has no row through the root's cut, where the writer may still have some.
pub open spec fn covers(writer: Head, replay: Head) -> bool {
    &&& has_all(writer.times, replay.times)
    &&& writer.tables.len() == replay.tables.len()
    &&& forall|i: int| 0 <= i < writer.tables.len() ==> has_all(writer.tables[i], #[trigger] replay.tables[i])
}

pub open spec fn marks_cover(writer: Head, replay: Head) -> bool {
    &&& at_least(writer.times.flushed, replay.times.flushed)
    &&& writer.tables.len() == replay.tables.len()
    &&& forall|i: int| 0 <= i < writer.tables.len() ==>
        at_least(writer.tables[i].flushed, (#[trigger] replay.tables[i]).flushed)
}

/// The batch times where a file record names them, on one node: they gain the file, or the catalog reaches the cut without
/// it. They stay live either way.
pub open spec fn took(t: Table, next: Table, cut: u64) -> bool {
    landed(t, next, cut) || next == t && t.flushed is Some && cut <= t.flushed->0
}

/// The record moves the table that it names, and no other.
pub open spec fn lands_in(h: Head, next: Head, table: Option<int>, cut: u64) -> bool {
    &&& if table is None { took(h.times, next.times, cut) } else { next.times == h.times }
    &&& next.tables.len() == h.tables.len()
    &&& forall|i: int| 0 <= i < h.tables.len() ==>
        if table == Some(i) { moved(h.tables[i], #[trigger] next.tables[i], cut) } else { next.tables[i] == h.tables[i] }
}

/// `next`, at `at`, is `h` after the record.
pub open spec fn folds<W>(h: Head, next: Head, one: Folded<W>, at: nat, names: Seq<Name>) -> bool {
    match one {
        Folded::Decision(s, rows) => s.at == at && staged_as(s, rows) && puts(h, next, rows, names),
        Folded::File(f) => {
            &&& f.cut < at
            &&& lands_in(h, f.landing, f.table, f.cut)
            &&& views(f.times, f.tables, f.landing, f.cut)
            &&& decided(f.times, f.tables, f.cut, f.leaving)
            &&& absorbed(f.landing, next, f.leaving, f.cut)
        },
        Folded::Other => unmoved(h, next),
    }
}

/// The writer and a replaying node fold the same record.
pub open spec fn one_record<W, X>(a: Folded<W>, b: Folded<X>) -> bool {
    match (a, b) {
        (Folded::Decision(s, _), Folded::Decision(t, _)) => s == t,
        (Folded::File(f), Folded::File(g)) => f.cut == g.cut && f.table == g.table,
        (Folded::Other, Folded::Other) => true,
        _ => false,
    }
}

/// One table at most moves, so the head is one that `group_safe` admits. That table keeps its live rows above the cut and
/// every other one keeps them all.
proof fn lands_with_its_rows(h: Head, landing: Head, table: Option<int>, cut: u64)
    requires lands_in(h, landing, table, cut),
    ensures
        partly(h, landing, cut),
        landing.times.live == h.times.live,
        landing.tables.len() == h.tables.len(),
        forall|i: int, p: nat| 0 <= i < h.tables.len() ==> #[trigger] landing.tables[i].live.contains(p)
            == (h.tables[i].live.contains(p) && (table == Some(i) ==> cut < p)),
{
    assert forall|i: int| 0 <= i < h.tables.len() implies
        #[trigger] landing.tables[i] == h.tables[i] || moved(h.tables[i], landing.tables[i], cut) by {}
    assert forall|i: int, p: nat| 0 <= i < h.tables.len() implies #[trigger] landing.tables[i].live.contains(p)
        == (h.tables[i].live.contains(p) && (table == Some(i) ==> cut < p)) by {
        if table == Some(i) {
            assert(moved(h.tables[i], landing.tables[i], cut));
        } else {
            assert(landing.tables[i] == h.tables[i]);
        }
    }
}

/// The flushed positions stay covered: both nodes move the one table that the record names, to its one cut.
proof fn marks_follow(h: Head, k: Head, a: Head, b: Head, table: Option<int>, cut: u64)
    requires covers(h, k), lands_in(h, a, table, cut), lands_in(k, b, table, cut),
    ensures marks_cover(a, b),
{
    assert(at_least(a.times.flushed, b.times.flushed));
    assert forall|i: int| 0 <= i < a.tables.len() implies
        at_least(a.tables[i].flushed, (#[trigger] b.tables[i]).flushed) by {
        assert(has_all(h.tables[i], k.tables[i]));
        if table == Some(i) {
            assert(moved(h.tables[i], a.tables[i], cut) && moved(k.tables[i], b.tables[i], cut));
        } else {
            assert(a.tables[i] == h.tables[i] && b.tables[i] == k.tables[i]);
        }
    }
}

/// The writer lets rows go on a file record only if the replaying node lets them go too. The rows of the table that the
/// record names leave on both. `decide` keeps the rest while some table has a live row that its files do not reach, and what
/// the replaying node has so, the writer has so.
proof fn files_keep_the_cover(h: Head, k: Head, h2: Head, k2: Head, f: Filed, g: Filed)
    requires
        covers(h, k), f.cut == g.cut, f.table == g.table,
        lands_in(h, f.landing, f.table, f.cut), views(f.times, f.tables, f.landing, f.cut),
        decided(f.times, f.tables, f.cut, f.leaving), absorbed(f.landing, h2, f.leaving, f.cut),
        lands_in(k, g.landing, g.table, g.cut), views(g.times, g.tables, g.landing, g.cut),
        decided(g.times, g.tables, g.cut, g.leaving), absorbed(g.landing, k2, g.leaving, g.cut),
    ensures covers(h2, k2),
{
    let cut = f.cut;
    let (a, b) = (f.landing, g.landing);
    lands_with_its_rows(h, a, f.table, cut);
    lands_with_its_rows(k, b, g.table, cut);
    marks_follow(h, k, a, b, f.table, cut);
    assert(has_all(a.times, b.times));
    assert forall|i: int| 0 <= i < a.tables.len() implies has_all(a.tables[i], #[trigger] b.tables[i]) by {
        assert(has_all(h.tables[i], k.tables[i]));
        assert forall|p: nat| #[trigger] b.tables[i].live.contains(p) implies a.tables[i].live.contains(p) by {
            assert(k.tables[i].live.contains(p));
        }
    }
    if f.leaving is Some && g.leaving is None {
        let i = choose|i: int| 0 <= i < g.tables.len() && (#[trigger] g.tables[i]).due(cut);
        seen(f.tables[i], a.tables[i], cut);
        seen(g.tables[i], b.tables[i], cut);
        assert(has_all(a.tables[i], b.tables[i]));
        let p = choose|p: nat| #[trigger] b.tables[i].live.contains(p) && p <= cut;
        assert(a.tables[i].live.contains(p));
        assert(f.tables[i].due(cut));
        assert(false);
    }
    if f.leaving is Some {
        let (through, further) = (f.leaving->0 as nat, g.leaving->0 as nat);
        assert(through <= further);
        assert(left(a.times, h2.times, through) && left(b.times, k2.times, further));
        assert forall|p: nat| #[trigger] k2.times.live.contains(p) implies h2.times.live.contains(p) by {
            assert(b.times.live.contains(p));
            assert(a.times.live.contains(p));
        }
        assert forall|i: int| 0 <= i < h2.tables.len() implies has_all(h2.tables[i], #[trigger] k2.tables[i]) by {
            assert(left(a.tables[i], h2.tables[i], cut as nat) && left(b.tables[i], k2.tables[i], cut as nat));
            assert(has_all(a.tables[i], b.tables[i]));
            assert forall|p: nat| #[trigger] k2.tables[i].live.contains(p) implies h2.tables[i].live.contains(p) by {
                assert(b.tables[i].live.contains(p));
                assert(a.tables[i].live.contains(p));
            }
        }
    } else if g.leaving is Some {
        let further = g.leaving->0 as nat;
        assert(left(b.times, k2.times, further));
        assert forall|p: nat| #[trigger] k2.times.live.contains(p) implies h2.times.live.contains(p) by {
            assert(b.times.live.contains(p));
        }
        assert forall|i: int| 0 <= i < h2.tables.len() implies has_all(h2.tables[i], #[trigger] k2.tables[i]) by {
            assert(left(b.tables[i], k2.tables[i], cut as nat));
            assert(has_all(a.tables[i], b.tables[i]));
            assert forall|p: nat| #[trigger] k2.tables[i].live.contains(p) implies h2.tables[i].live.contains(p) by {
                assert(b.tables[i].live.contains(p));
            }
        }
    }
}

/// The writer still has every live row of the replaying node after both folded one more record.
pub proof fn one_record_keeps_the_cover<W, X>(
    h: Head, k: Head, h2: Head, k2: Head, a: Folded<W>, b: Folded<X>, at: nat, names: Seq<Name>,
)
    requires covers(h, k), one_record(a, b), folds(h, h2, a, at, names), folds(k, k2, b, at, names),
    ensures covers(h2, k2),
{
    match (a, b) {
        (Folded::Decision(s, rows), Folded::Decision(_, others)) => {
            assert(stamped(rows).0 == at && stamped(others).0 == at) by { reveal(staged_as); }
            assert(has_all(h2.times, k2.times));
            assert forall|i: int| 0 <= i < h2.tables.len() implies has_all(h2.tables[i], #[trigger] k2.tables[i]) by {
                assert(has_all(h.tables[i], k.tables[i]));
                assert(put_in(h.tables[i], h2.tables[i], shown(rows, names[i])));
                assert(put_in(k.tables[i], k2.tables[i], shown(others, names[i])));
                assert forall|p: nat| #[trigger] k2.tables[i].live.contains(p) implies h2.tables[i].live.contains(p) by {
                    at_the_record(s, rows, names[i], p);
                    at_the_record(s, others, names[i], p);
                }
            }
        },
        (Folded::File(f), Folded::File(g)) => files_keep_the_cover(h, k, h2, k2, f, g),
        _ => {
            assert forall|i: int| 0 <= i < h2.tables.len() implies has_all(h2.tables[i], #[trigger] k2.tables[i]) by {
                assert(still(h.tables[i], h2.tables[i]) && still(k.tables[i], k2.tables[i]));
                assert(has_all(h.tables[i], k.tables[i]));
            }
        },
    }
}

/// Every row of `next` through `cut` is a row of `h`, in the same table.
pub open spec fn within(next: Head, h: Head, cut: nat) -> bool {
    &&& next.tables.len() == h.tables.len()
    &&& forall|p: nat| #[trigger] next.times.live.contains(p) && p <= cut ==> h.times.live.contains(p)
    &&& forall|i: int, p: nat| 0 <= i < h.tables.len() && p <= cut && #[trigger] next.tables[i].live.contains(p)
        ==> h.tables[i].live.contains(p)
}

/// A record above the cut adds no row through the cut.
proof fn a_later_record_adds_no_row<W>(h: Head, next: Head, one: Folded<W>, at: nat, cut: nat, names: Seq<Name>)
    requires folds(h, next, one, at, names), cut < at,
    ensures within(next, h, cut),
{
    match one {
        Folded::Decision(s, rows) => {
            assert(stamped(rows).0 == at) by { reveal(staged_as); }
            assert forall|i: int, p: nat| 0 <= i < h.tables.len() && p <= cut && #[trigger] next.tables[i].live.contains(p)
                implies h.tables[i].live.contains(p) by {
                assert(put_in(h.tables[i], next.tables[i], shown(rows, names[i])));
                at_the_record(s, rows, names[i], p);
            }
        },
        Folded::File(f) => {
            lands_with_its_rows(h, f.landing, f.table, f.cut);
            assert forall|i: int, p: nat| 0 <= i < h.tables.len() && p <= cut && #[trigger] next.tables[i].live.contains(p)
                implies h.tables[i].live.contains(p) by {
                if f.leaving is Some { assert(left(f.landing.tables[i], next.tables[i], f.cut as nat)); }
                assert(f.landing.tables[i].live.contains(p));
            }
        },
        Folded::Other => {
            assert forall|i: int, p: nat| 0 <= i < h.tables.len() && p <= cut && #[trigger] next.tables[i].live.contains(p)
                implies h.tables[i].live.contains(p) by {
                assert(still(h.tables[i], next.tables[i]));
            }
        },
    }
}

/// A node along the log: its head after each record, the record, and its position.
pub ghost struct Node<W> {
    pub heads: Seq<Head>,
    pub folded: Seq<Folded<W>>,
}

/// `heads[i + 1]` is `heads[i]` after the record at `ats[i]`.
pub open spec fn follows<W>(node: Node<W>, ats: Seq<nat>, names: Seq<Name>) -> bool {
    &&& node.heads.len() == ats.len() + 1 && node.folded.len() == ats.len()
    &&& forall|i: int| 0 <= i < ats.len() ==>
        folds(node.heads[i], node.heads[i + 1], #[trigger] node.folded[i], ats[i], names)
}

pub open spec fn one_log<W, X>(a: Node<W>, b: Node<X>, ats: Seq<nat>) -> bool {
    forall|i: int| 0 <= i < ats.len() ==> one_record(#[trigger] a.folded[i], b.folded[i])
}

/// After the same records the writer has every live row of the replaying node.
pub proof fn the_cover_lasts<W, X>(writer: Node<W>, replay: Node<X>, ats: Seq<nat>, names: Seq<Name>, j: int)
    requires
        follows(writer, ats, names), follows(replay, ats, names), one_log(writer, replay, ats),
        covers(writer.heads[0], replay.heads[0]), 0 <= j <= ats.len(),
    ensures covers(writer.heads[j], replay.heads[j]),
    decreases j,
{
    if j > 0 {
        let i = j - 1;
        the_cover_lasts(writer, replay, ats, names, i);
        assert(one_record(writer.folded[i], replay.folded[i]));
        assert(folds(writer.heads[i], writer.heads[i + 1], writer.folded[i], ats[i], names));
        assert(folds(replay.heads[i], replay.heads[i + 1], replay.folded[i], ats[i], names));
        one_record_keeps_the_cover(
            writer.heads[i], replay.heads[i], writer.heads[i + 1], replay.heads[i + 1],
            writer.folded[i], replay.folded[i], ats[i], names,
        );
    }
}

proof fn no_row_arrives_late<W>(b: Node<W>, ats: Seq<nat>, names: Seq<Name>, j: int, k: int, cut: nat)
    requires
        follows(b, ats, names), 0 <= j <= k <= ats.len(),
        forall|i: int| j <= i < ats.len() ==> cut < #[trigger] ats[i],
    ensures within(b.heads[k], b.heads[j], cut),
    decreases k - j,
{
    if j < k {
        no_row_arrives_late(b, ats, names, j, k - 1, cut);
        assert(cut < ats[k - 1]);
        assert(folds(b.heads[k - 1], b.heads[k], b.folded[k - 1], ats[k - 1], names));
        a_later_record_adds_no_row(b.heads[k - 1], b.heads[k], b.folded[k - 1], ats[k - 1], cut, names);
        assert forall|i: int, p: nat| 0 <= i < b.heads[j].tables.len() && p <= cut
            && #[trigger] b.heads[k].tables[i].live.contains(p) implies b.heads[j].tables[i].live.contains(p) by {
            assert(b.heads[k - 1].tables[i].live.contains(p));
        }
        assert forall|p: nat| #[trigger] b.heads[k].times.live.contains(p) && p <= cut implies
            b.heads[j].times.live.contains(p) by {
            assert(b.heads[k - 1].times.live.contains(p));
        }
    }
}

/// What a flush rests on. The writer froze its tail through `cut` after `j`
/// records, with every record through the cut folded. A node that replays the log and has folded `k` records, `k` at least
/// `j`, comes to the file record of that flush. Each row and each batch time that this node has live through the cut was
/// in the tail that the writer froze.
pub proof fn froze<W, X>(writer: Node<W>, replay: Node<X>, ats: Seq<nat>, names: Seq<Name>, j: int, k: int, cut: nat)
    requires
        follows(writer, ats, names), follows(replay, ats, names), one_log(writer, replay, ats),
        covers(writer.heads[0], replay.heads[0]), 0 <= j <= k <= ats.len(),
        forall|i: int| j <= i < ats.len() ==> cut < #[trigger] ats[i],
    ensures within(replay.heads[k], writer.heads[j], cut),
{
    the_cover_lasts(writer, replay, ats, names, j);
    no_row_arrives_late(replay, ats, names, j, k, cut);
    let (w, r) = (writer.heads[j], replay.heads[j]);
    assert forall|i: int, p: nat| 0 <= i < w.tables.len() && p <= cut
        && #[trigger] replay.heads[k].tables[i].live.contains(p) implies w.tables[i].live.contains(p) by {
        assert(r.tables[i].live.contains(p));
        assert(has_all(w.tables[i], r.tables[i]));
    }
    assert forall|p: nat| #[trigger] replay.heads[k].times.live.contains(p) && p <= cut implies w.times.live.contains(p) by {
        assert(r.times.live.contains(p));
    }
}

/// Separating case. A writer that freezes before it folded a record at or below the cut misses the row of that record: the
/// replaying node has it live and the frozen tail does not hold it. So the premise on `ats` is needed.
pub proof fn a_tail_frozen_too_early_misses_a_row<W>(
    h: Head, next: Head, s: Said, rows: W, names: Seq<Name>, i: int, cut: nat,
)
    requires
        folds(h, next, Folded::Decision(s, rows), s.at, names), s.at <= cut, 0 <= i < h.tables.len(),
        s.writes(names[i]), !h.tables[i].live.contains(s.at),
    ensures !within(next, h, cut),
{
    at_the_record(s, rows, names[i], s.at);
    assert(put_in(h.tables[i], next.tables[i], shown(rows, names[i])));
    assert(next.tables[i].live.contains(s.at));
}

}
