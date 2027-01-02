//! Compose restore settlement with writer replacement and with recovery from
//! a checkpoint whose older log records are gone. A restore's evidence can be
//! rebuilt from nothing but its record, so a missing record is a proof failure.

use crate::settle::{Row, newest, recorded};
use vstd::prelude::*;

verus! {

/// The records above `floor` are exactly a suffix of the whole log.
spec fn above(rows: Seq<Row>, n: int, floor: u64) -> bool {
    &&& 0 <= n <= rows.len()
    &&& forall|i: int| 0 <= i < n ==> (#[trigger] rows[i]).slot <= floor
    &&& forall|i: int| n <= i < rows.len() ==> (#[trigger] rows[i]).slot > floor
}

proof fn increasing(rows: Seq<Row>, i: int)
    requires recorded(rows), 0 <= i < rows.len() - 1,
    ensures rows[i].link.marker.0 < rows.last().link.marker.0,
    decreases rows.len(),
{
    newest(rows);
    let old = rows.drop_last();
    assert(old[i] == rows[i]);
    if i < old.len() - 1 { increasing(old, i); }
}

fn copied(rows: &Vec<Row>) -> (out: Vec<Row>)
    ensures out@ == rows@,
{
    let mut out = Vec::new();
    let mut i = 0;
    while i < rows.len()
        invariant i <= rows@.len(), out@ == rows@.take(i as int),
        decreases rows.len() - i,
    {
        out.push(rows[i]);
        i += 1;
        proof { assert(out@ =~= rows@.take(i as int)); }
    }
    proof { assert(out@ =~= rows@); }
    out
}

proof fn landed(old: Seq<Row>, row: Row, n: int, floor: u64)
    requires above(old, n, floor), floor < row.slot,
    ensures
        above(old.push(row), n, floor),
        old.push(row).skip(n) == old.skip(n).push(row),
        old.push(row).take(n) == old.take(n),
{
    let rows = old.push(row);
    assert(rows.skip(n) =~= old.skip(n).push(row));
    assert(rows.take(n) =~= old.take(n));
    assert forall|i: int| 0 <= i < n implies (#[trigger] rows[i]).slot <= floor by { assert(rows[i] == old[i]); }
    assert forall|i: int| n <= i < rows.len() implies (#[trigger] rows[i]).slot > floor by {
        if i < old.len() { assert(rows[i] == old[i]); }
    }
}

proof fn held_back(old: Seq<Row>, row: Row, n: int, floor: u64)
    requires above(old, n, floor),
    ensures 0 <= n < old.push(row).len(),
{}

/// Find the record of the restore at `marker` among those the log still has.
fn read(log: &Vec<Row>, marker: u64, Ghost(rows): Ghost<Seq<Row>>) -> (out: Row)
    requires
        recorded(rows), 0 < log@.len() <= rows.len(), log@ == rows.skip(rows.len() - log@.len()),
        marker == rows.last().link.marker.0,
    ensures out == rows.last(),
{
    hide(recorded);
    let ghost gone = rows.len() - log@.len();
    let mut i = 0;
    proof { assert(log@.last() == rows.last()); }
    while i < log.len()
        invariant_except_break
            forall|j: int| 0 <= j < i ==> (#[trigger] log@[j]).link.marker.0 != marker,
        invariant
            recorded(rows), 0 < log@.len() <= rows.len(), gone == rows.len() - log@.len(), log@ == rows.skip(gone),
            marker == rows.last().link.marker.0, i <= log@.len(), log@.last() == rows.last(),
        ensures i < log@.len(), log@[i as int].link.marker.0 == marker,
        decreases log.len() - i,
    {
        if log[i].link.marker.0 == marker { break; }
        i += 1;
        proof { if i == log@.len() { assert(log@[i - 1] == log@.last()); } }
    }
    proof {
        assert(log@[i as int] == rows[gone + i]);
        if gone + i < rows.len() - 1 { increasing(rows, gone + i); }
    }
    log[i]
}

#[verifier::spinoff_prover]
proof fn ascending(rows: Seq<Row>, i: int, j: int)
    requires recorded(rows), 0 <= i < j < rows.len(),
    ensures rows[i].slot < rows[j].slot,
    decreases j - i,
{
    if i < j - 1 { ascending(rows, i, j - 1); }
    assert(rows[j - 1].slot < rows[j].slot);
}

proof fn applied(rows: Seq<Row>, end: u64)
    requires recorded(rows), rows.len() > 0 ==> rows.last().slot <= end,
    ensures above(rows, rows.len() as int, end),
{
    hide(recorded);
    assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i]).slot <= end by {
        if i < rows.len() - 1 { ascending(rows, i, rows.len() - 1); }
    }
}

} // verus!
