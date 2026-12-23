//! What a join relies on when it ends the output rows of one probe row after another.

use crate::probe_rows::ProbeRows;
use vstd::prelude::*;

verus! {

/// The output rows up to `end` that no probe row wrote before are those of `row`, whether they took a run or not, and the
/// next probe row may follow.
fn an_ended_row_wrote_the_rows_up_to_its_end(rows: ProbeRows, row: usize, end: usize) -> (out: ProbeRows)
    requires rows.well(), rows.takes(row as int), rows.total() <= end,
    ensures
        out.well(), out.total() == end, out.extends(rows, row as int),
        forall|later: int| row < later ==> #[trigger] out.takes(later),
{
    let mut out = rows;
    if let Some(count) = out.end_row(row, end) {
        let _ = out.push(row, count);
    }
    out
}

}
