use vstd::prelude::*;

use crate::counted_row::recount;

verus! {

/// A row that moves inside the range leaves the count as it was, and one that moves out of it is counted out.
pub fn a_moved_row_counts_where_it_was(count: u64) -> (out: (u64, u64))
    ensures out.0 == count, out.1 == if count == 0 { 0int } else { count - 1 },
{
    (recount(count, true, false, true), recount(count, true, false, false))
}

/// A row that comes into the range and leaves it again within a decision changes nothing.
pub fn a_row_counted_in_and_out_changes_nothing(count: u64) -> (back: u64)
    requires count < u64::MAX,
    ensures back == count,
{
    let counted = recount(count, false, false, true);
    recount(counted, false, true, false)
}

}
