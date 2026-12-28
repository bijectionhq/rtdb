//! The one order of dates, local times and instants.
//!
//! Two local times compare by their readings, and a local time beside an instant by where its zone puts it. That these two
//! ways make one order without a cycle is so only where one zone placed all of them. Each key has a [`rung`] on one
//! ladder, and LAW `dates_follow_their_rungs` says that both ways compare the rungs.

#![allow(unexpected_cfgs)]

use super::{
    key::{OrderKey, is_date, place_of}, local_time::LocalTime, node::{KeyHead, Rest, place_rule}, placed::{is_utc, placed_by, shows},
    settled::settled_order,
};
use {
    rtdb_value::scalar_order::{int_order, then_order},
    rtdb_scalar::truth::Order,
    crate::{ tree::{chains, exchanges},
        zone::{Zone, a_later_reading_never_resolves_earlier, changes, in_gap, steady, unchanged},
    },
};
use vstd::prelude::*;

verus! {

/// The place of a date or a time among all others: a second, then whether a clock shows it there, then what tells it from
/// the others. The readings that one change skipped stand together before the instant of the change.
pub open spec fn rung(key: OrderKey<'_>) -> (int, int, int, int) {
    match key {
        OrderKey::Day(day) => (day * 86_400, 1, 0, 0),
        OrderKey::Instant(instant) => (instant.second() as int, 1, instant.nano() as int, 0),
        OrderKey::Local(local) => match local.skipped() {
            None => (local.resolved().second() as int, 1, local.resolved().nano() as int, 0),
            Some(change) => (change.second() as int, 0, local.shown().second() as int, local.shown().nano() as int),
        },
        _ => (0, 0, 0, 0),
    }
}

pub open spec fn rungs(a: (int, int, int, int), b: (int, int, int, int)) -> Order {
    then_order(int_order(a.0, b.0), then_order(int_order(a.1, b.1), then_order(int_order(a.2, b.2), int_order(a.3, b.3))))
}

/// In UTC each reading is its own instant.
proof fn utc_shows_each_reading(zone: Zone, local: LocalTime)
    requires is_utc(zone), placed_by(zone, OrderKey::Local(local)),
    ensures
        local.skipped() is None,
        local.resolved().second() == local.shown().second(), local.resolved().nano() == local.shown().nano(),
{
    let (offset, skipped) = choose|offset: int, skipped: Option<int>| #[trigger] shows(zone, local, offset, skipped);
    let reading = local.shown().second() as int;
    assert(unchanged(zone, reading, 0));
    if skipped is Some {
        let change = skipped->0;
        let (before, after) = choose|before: int, after: int| #[trigger] changes(zone, reading, change, before, after)
            && in_gap(change, before, after, reading);
        assert(zone(change) == after && zone(change - 1) == before);
    }
}

proof fn local_times_follow_their_rungs(zone: Zone, a: LocalTime, b: LocalTime)
    requires steady(zone), placed_by(zone, OrderKey::Local(a)), placed_by(zone, OrderKey::Local(b)),
    ensures settled_order(OrderKey::Local(a), OrderKey::Local(b)) == Some(rungs(rung(OrderKey::Local(a)), rung(OrderKey::Local(b)))),
{
    let (o, s) = choose|offset: int, skipped: Option<int>| #[trigger] shows(zone, a, offset, skipped);
    let (p, t) = choose|offset: int, skipped: Option<int>| #[trigger] shows(zone, b, offset, skipped);
    let (one, other) = (a.shown().second() as int, b.shown().second() as int);
    if one <= other {
        a_later_reading_never_resolves_earlier(zone, one, o, s, other, p, t);
    } else {
        a_later_reading_never_resolves_earlier(zone, other, p, t, one, o, s);
    }
}

// LAW: dates and times that one zone placed compare as their rungs do.
pub proof fn dates_follow_their_rungs<'a>(zone: Zone, a: OrderKey<'a>, b: OrderKey<'a>)
    requires steady(zone), is_date(a), is_date(b), placed_by(zone, a), placed_by(zone, b),
    ensures settled_order(a, b) == Some(rungs(rung(a), rung(b))),
{
    match (a, b) {
        (OrderKey::Local(x), OrderKey::Local(y)) => { local_times_follow_their_rungs(zone, x, y); }
        (OrderKey::Local(x), OrderKey::Day(_)) => { utc_shows_each_reading(zone, x); }
        (OrderKey::Day(_), OrderKey::Local(y)) => { utc_shows_each_reading(zone, y); }
        (OrderKey::Local(x), OrderKey::Instant(_)) => {
            let (o, s) = choose|offset: int, skipped: Option<int>| #[trigger] shows(zone, x, offset, skipped);
        }
        (OrderKey::Instant(_), OrderKey::Local(y)) => {
            let (o, s) = choose|offset: int, skipped: Option<int>| #[trigger] shows(zone, y, offset, skipped);
        }
        _ => {}
    }
}

// LAW: dates and times that one zone placed and that tie have one place, which is what their hash reads.
pub proof fn dates_that_tie_have_one_place<'a>(zone: Zone, a: OrderKey<'a>, b: OrderKey<'a>)
    requires
        steady(zone), is_date(a), is_date(b), placed_by(zone, a), placed_by(zone, b), settled_order(a, b) == Some(Order::Equal),
    ensures place_of(a) == place_of(b),
{
    dates_follow_their_rungs(zone, a, b);
    assert(rung(a) == rung(b));
}

// LAW: dates, local times and instants that one zone placed stand in one total order.
pub proof fn dates_of_one_zone_stand<'a>(rest: Rest<'a>, zone: Zone, a: OrderKey<'a>, b: OrderKey<'a>, c: OrderKey<'a>)
    requires
        steady(zone), is_date(a), is_date(b), is_date(c),
        placed_by(zone, a), placed_by(zone, b), placed_by(zone, c),
    ensures
        exchanges(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b)),
        chains(place_rule(rest), KeyHead::Key(a), KeyHead::Key(b), KeyHead::Key(c)),
{
    dates_follow_their_rungs(zone, a, b);
    dates_follow_their_rungs(zone, b, a);
    dates_follow_their_rungs(zone, b, c);
    dates_follow_their_rungs(zone, a, c);
}

} // verus!
