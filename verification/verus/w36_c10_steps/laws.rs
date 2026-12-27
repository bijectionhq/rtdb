//! Composition laws for the partition date of a file by recency and for the staged objects of a derived copy.

use vstd::prelude::*;

verus! {

/// A later instant is never of an earlier day, so rows in the order of their recency have their dates in order.
proof fn days_follow_the_instants(day: int, later_day: int, micros: int, later: int)
    requires route::begins_before(day, micros), route::begins_before(later_day, later), micros <= later,
    ensures day <= later_day,
{
}

/// The date of a week is a Monday, and it does not precede the instant that it was made of. A read that skips a file by its
/// date loses no row of it.
proof fn a_week_ends_on_a_monday_after_its_rows(day: int, micros: int, weekday: int)
    requires route::begins_before(day, micros), weekday == (day + 3) % 7 + 1,
    ensures
        (day + (8 - weekday) + 3) % 7 == 0,
        micros <= 86_400_000_000 * (day + (8 - weekday)),
{
}

/// A period holds the month that it was made of, and ends within the year.
proof fn a_period_holds_its_month(span: route::Span, month: int)
    requires 1 <= month <= 12,
    ensures
        1 <= route::first(span, month) <= month,
        month < route::first(span, month) + route::length(span) <= 13,
{
}

/// Once the destination has left the generation of the obligation, only a staging that did not end in a preparation is owed
/// a removal.
proof fn a_moved_destination_owes_an_open_staging_alone(copies: custody::Copies)
    ensures custody::owed(copies, false) <==> copies is Possible,
{
}

/// No refusal is lost: nothing is told only where neither the live head nor the cleanup was refused.
proof fn a_refusal_is_told_where_there_is_one<T>(live: Option<T>, cleanup: Option<T>)
    ensures custody::told(live, cleanup) is None <==> live is None && cleanup is None,
{
}

}
