//! Composition laws for the decisions of relational reads and purge reports.

use vstd::prelude::*;

verus! {

/// A page that keeps to what it was asked for never overruns what is left of the read, and brings its end nearer once it has a row.
proof fn a_page_within_its_limit_shortens_the_read(left: int, most: int, taken: int)
    requires 0 < taken <= relations::least(left, most),
    ensures 0 <= left - taken < left,
{
}

/// A read goes on only from a place where the page did not begin, so it never asks for one page twice.
proof fn a_read_goes_on_only_where_it_advanced(resumes: bool, repeats: bool)
    ensures relations::follows(resumes, repeats) is Next <==> resumes && !repeats,
{
}

/// A prefix is given to one input alone, whose rows come in one order.
proof fn a_prefix_cuts_one_input(scans: int, keys: int)
    requires relations::driven(scans, keys, true),
    ensures scans == 1,
{
}

/// A plan that joins takes a second input, so its tuples have a partner to come from.
proof fn a_join_reads_another_input(scans: int, keys: int, prefix: bool)
    requires relations::driven(scans, keys, prefix), keys > 0,
    ensures scans >= 2, !prefix,
{
}

/// An inner join gives a tuple exactly where both of its sides agree on whether there is a partner.
proof fn a_tuple_needs_both_of_its_sides(joins: bool, partner: bool)
    ensures
        !(relations::paired(joins, partner) is Missing) <==> joins == partner,
        relations::paired(joins, partner) is Joined ==> partner,
{
}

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
