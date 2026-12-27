//! Composition laws for the feeds and reads of a hosted database, and for the rows that an index counts wrong for good.

use crate::left_counts_step as left;
use vstd::prelude::*;

verus! {

/// A count never goes down and never leaves its type, and it stands still only when it is full.
proof fn a_count_never_goes_down(rows: int)
    requires 0 <= rows <= u64::MAX,
    ensures
        rows <= left::counted(rows) <= u64::MAX,
        left::counted(rows) == rows ==> rows == u64::MAX,
{
}

/// Of two indexes, the one that counted more rows wrong is never told of fewer after both take one more.
proof fn counts_keep_their_order(fewer: int, more: int)
    requires 0 <= fewer <= more <= u64::MAX,
    ensures left::counted(fewer) <= left::counted(more),
{
}

}
