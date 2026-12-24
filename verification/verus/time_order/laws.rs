// The order of dates, local timestamps and instants is the order of time.

use crate::{
    instant::Instant,
    local_time::{LocalTime, day_order, instant_order, place_at},
    scalar_order::int_order,
};
use vstd::prelude::*;

verus! {

// LAW: two instants order as their nanoseconds since the epoch.
pub proof fn instants_order_as_time(left: Instant, right: Instant)
    requires left.nano() < 1_000_000_000, right.nano() < 1_000_000_000,
    ensures instant_order(left, right) == int_order(left.since_epoch(), right.since_epoch()),
{
    left.counts_its_nanoseconds();
    right.counts_its_nanoseconds();
}

// LAW: a day stands beside an instant as its midnight in UTC does.
pub proof fn a_day_is_its_midnight(day: i64, instant: Instant)
    requires instant.nano() < 1_000_000_000,
    ensures day_order(day, instant) == int_order(day * 86_400 * 1_000_000_000, instant.since_epoch()),
{
    instant.counts_its_nanoseconds();
}

// LAW: a local time ties with an instant exactly when both have one place, so what a hash reads never parts two
// that are equal.
pub proof fn a_tie_is_one_place(local: LocalTime, instant: Instant)
    ensures local.beside(instant) is Equal <==> local.placed_at() == place_at(instant),
{
}

// LAW: a local time never stands before an instant and after a later one.
pub proof fn a_place_keeps_the_order_of_instants(local: LocalTime, first: Instant, second: Instant)
    requires instant_order(first, second) is Less, !(local.beside(first) is Greater),
    ensures local.beside(second) is Less,
{
}

}
