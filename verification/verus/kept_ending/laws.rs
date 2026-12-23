// What the kept totals rely on (`rtdb_index::kept_total::KeptEvent`).
use crate::ending::{ending, precedes, Ending};
use vstd::prelude::*;

verus! {

/// Once a row expired, no later cut ends it as an erase would.
proof fn an_expired_row_is_never_erased(version: (i64, u64), deadline: Option<i64>, first: (i64, u64), later: (i64, u64))
    requires
        ending(version, deadline, first) == Ending::Expiry,
        precedes(first, later),
    ensures ending(version, deadline, later) == Ending::Expiry,
{
}

/// A row without a deadline never expires.
proof fn a_row_without_a_deadline_never_expires(version: (i64, u64), cut: (i64, u64))
    ensures ending(version, None, cut) != Ending::Expiry,
{
}

}
