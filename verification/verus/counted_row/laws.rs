use vstd::prelude::*;

use crate::counted_row::recount;

verus! {

/// A row that moves inside the range leaves the count as it was, and one that moves out of it is counted out.
pub fn a_moved_row_counts_where_it_was(count: u64)
    requires 0 < count < u64::MAX,
{
    let stayed = recount(count, true, false, true);
    assert(stayed == count);
    let left = recount(count, true, false, false);
    assert(left == count - 1);
}

/// A row that comes into the range and leaves it again within a decision changes nothing.
pub fn a_row_counted_in_and_out_changes_nothing(count: u64)
    requires count < u64::MAX - 1,
{
    let counted = recount(count, false, false, true);
    let back = recount(counted, false, true, false);
    assert(back == count);
}

}
