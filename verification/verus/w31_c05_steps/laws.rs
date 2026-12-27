//! Composition laws for the decisions of relational reads and purge reports.

use crate::purge_w31_step as report;
use vstd::prelude::*;

verus! {






/// A line that stands and counts with no time is owed, so a purge without an owed line has a time.
proof fn a_line_without_a_time_is_owed(pending: bool, settled: Option<i64>, observed: i64)
    requires report::dated(pending, settled, observed), report::counted(pending, settled) is None,
    ensures pending,
{
}

/// No line of a report that stands brings a time after the report was observed.
proof fn no_counted_time_follows_the_report(pending: bool, settled: Option<i64>, observed: i64)
    requires report::dated(pending, settled, observed),
    ensures report::counted(pending, settled) matches Some(at) ==> at <= observed,
{
}

/// A report that stands still stands when it is observed later.
proof fn a_line_that_stands_stands_later(pending: bool, settled: Option<i64>, observed: i64, later: i64)
    requires observed <= later, report::dated(pending, settled, observed),
    ensures report::dated(pending, settled, later),
{
}

}
