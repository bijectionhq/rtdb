//! Laws of the index that says whether a decision may commit on reads of an older head.

use super::reach::{Marks, Newest, Reach};
use vstd::prelude::*;

verus! {

/// One recorded write, for one table and one row of it.
pub(crate) struct Write {
    pub(crate) position: u64,
    /// It may have changed every read.
    pub(crate) everything: bool,
    pub(crate) reach: Reach,
}

pub(crate) open spec fn row_changed(writes: Seq<Write>, snapshot: u64) -> bool {
    exists|i: int| 0 <= i < writes.len() && snapshot < (#[trigger] writes[i]).position
        && (writes[i].everything || writes[i].reach.reaches_row())
}

pub(crate) open spec fn keys_changed(writes: Seq<Write>, snapshot: u64) -> bool {
    exists|i: int| 0 <= i < writes.len() && snapshot < (#[trigger] writes[i]).position
        && (writes[i].everything || writes[i].reach.reaches_keys())
}

/// READ-CONFLICT-1: the index names a row or a table as changed above a snapshot exactly if one of the writes above the
/// snapshot may have changed it, whatever the order that the writes were recorded in.
fn no_write_above_a_snapshot_is_missed(writes: &Vec<Write>, nothing: Newest, snapshot: u64) -> (out: (bool, bool))
    requires nothing.0 == 0,
    ensures
        out.0 == row_changed(writes@, snapshot),
        out.1 == keys_changed(writes@, snapshot),
{
    let mut everything = nothing;
    let mut marks = Marks { any: nothing, whole: nothing };
    let mut row = nothing;
    let mut i: usize = 0;
    while i < writes.len()
        invariant
            i <= writes@.len(),
            (snapshot < everything.0) == (exists|j: int| 0 <= j < i && snapshot < (#[trigger] writes@[j]).position
                && writes@[j].everything),
            (snapshot < marks.any.0) == (exists|j: int| 0 <= j < i && snapshot < (#[trigger] writes@[j]).position
                && !writes@[j].everything && writes@[j].reach.reaches_keys()),
            (snapshot < marks.whole.0) == (exists|j: int| 0 <= j < i && snapshot < (#[trigger] writes@[j]).position
                && !writes@[j].everything && writes@[j].reach.whole),
            (snapshot < row.0) == (exists|j: int| 0 <= j < i && snapshot < (#[trigger] writes@[j]).position
                && !writes@[j].everything && writes@[j].reach.named),
        decreases writes@.len() - i,
    {
        let write = &writes[i];
        assert(*write == writes@[i as int]);
        if write.everything {
            everything.record(write.position);
        } else {
            marks.record(write.reach, write.position);
            if write.reach.named { row.record(write.position); }
        }
        i += 1;
    }
    let every = everything.after(snapshot);
    (every || marks.row_after(row, snapshot), every || marks.any.after(snapshot))
}

/// READ-CONFLICT-2: a record that is dropped changes the answer for no snapshot whose next write is still kept.
fn a_dropped_record_lies_at_or_below_every_snapshot(row: Newest, oldest: u64, snapshot: u64) -> (kept: bool)
    requires oldest <= snapshot + 1,
    ensures !kept ==> !(snapshot < row.0),
{
    row.kept_from(oldest)
}

/// READ-CONFLICT-3: a write that reached a range or a row of a table reached the table, so a range is compared with the
/// single writes only where the index names its table.
fn a_table_without_a_new_write_has_no_changed_range(range: Reach, table: Reach) -> (out: (bool, bool))
    requires range.whole == table.whole, range.unordered == table.unordered, range.named ==> table.named,
    ensures
        out.0 ==> out.1,
        range.reaches_row() ==> out.1,
{
    (range.keys(), table.keys())
}

}
