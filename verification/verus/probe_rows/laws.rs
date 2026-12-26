//! What a join relies on when it ends the output rows of one probe row after another.

use crate::probe_rows::ProbeRows;
use crate::join_growth;
use vstd::prelude::*;

verus! {

/// When the last position in the old allocation has been written, the requested
/// replacement fits the next row and respects the caller's position limit.
fn another_join_row(len: usize, limit: usize, item: usize) -> (out: Option<(usize, usize)>)
    requires len < limit,
    ensures
        out matches Some((held, temporary)) ==> {
            &&& held == join_growth::next_capacity_spec(len as nat, limit as nat) * item + 256
            &&& temporary == len * item
        },
        out is None ==> join_growth::next_capacity_spec(len as nat, limit as nat) * item + 256 > usize::MAX
            || len * item > usize::MAX,
{
    let action = join_growth::admission(len, len, limit);
    assert(action is Grow);
    let grown = join_growth::next_capacity(len, limit);
    assert(len + 1 <= grown <= limit);
    join_growth::charges(len, grown, item)
}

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
