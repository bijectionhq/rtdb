//! Interrupt a sequence of restores between each durable record and the
//! head's evidence of it. The writer settles the head before every append.

use crate::chain::{Named, accepts, available, legal, links};
use crate::interval::RestoreLink;
use vstd::prelude::*;

verus! {

/// One authenticated restore and the physical slot of its record.
#[derive(Clone, Copy)]
pub(super) struct Row { pub(super) named: Option<u64>, pub(super) link: RestoreLink, pub(super) slot: u64 }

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

} // verus!
