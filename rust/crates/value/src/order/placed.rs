//! How the key of a date or a timestamp takes its place from the zone that answers.
//!
//! Two keys that show one reading stand at one place only where one zone placed both. So each constructor says from whose
//! answers its key has its place ([`placed_by`]), and the law about the hash of two equal keys asks for one zone
//! (`key_word::equal_heads_have_one_word`).

#![allow(unexpected_cfgs)]

use super::{key::OrderKey, local_time::LocalTime};
use crate::instant_text::Instant;
#[cfg(verus_keep_ghost)]
use super::{key::place_of, local_time::{TimePlace, place_at}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a zone resolves a reading, and the transition that skipped it.
pub(super) type Found = (Instant, Option<Instant>);

#[cfg(verus_keep_ghost)]
verus! {

/// Where one zone puts the reading of a second and a nanosecond.
pub type Zone = spec_fn(int, int) -> TimePlace;

/// The place that an answer gives to a reading.
pub open spec fn place_found(reading: Instant, found: Found) -> TimePlace {
    match found.1 {
        None => place_at(found.0),
        Some(_) => TimePlace::Skipped { seconds: reading.second() as i128, nanos: reading.nano() },
    }
}

pub open spec fn placed_by(zone: Zone, key: OrderKey<'_>) -> bool {
    match key {
        OrderKey::Local(local) => local.placed_at() == zone(local.shown().second() as int, local.shown().nano() as int),
        OrderKey::Day(day) => place_of(key) == Some(zone(day * 86_400, 0)),
        _ => true,
    }
}

/// The zone puts every day at its midnight in UTC.
pub open spec fn is_utc(zone: Zone) -> bool {
    forall|day: i64| Some(#[trigger] zone(day * 86_400, 0)) == place_of(OrderKey::Day(day))
}

} // verus!

/// `reading` at the place that `locate` finds for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(zone): Ghost<Zone>
    requires
        call_requires(locate, (reading,)),
        forall|found: Found| #[trigger] call_ensures(locate, (reading,), Ok(found))
            ==> place_found(reading, found) == zone(reading.second() as int, reading.nano() as int),
    ensures
        out matches Ok(local) ==> local.shown() == reading && placed_by(zone, OrderKey::Local(local)),
        out matches Err(refusal) ==> call_ensures(locate, (reading,), Err(refusal)),
))]
fn local<E, F: FnOnce(Instant) -> Result<Found, E>>(reading: Instant, locate: F) -> Result<LocalTime, E> {
    match locate(reading) {
        Ok((instant, skipped_at)) => {
            let local = LocalTime { reading, instant, skipped_at };
            #[cfg(verus_keep_ghost)]
            proof! { local.shows_its_parts(); }
            Ok(local)
        }
        Err(refusal) => Err(refusal),
    }
}

/// The key of a timestamp: an instant where it has a zone of its own, and else its reading in `zone`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(zone): Ghost<Zone>
    requires
        call_requires(locate, (reading,)),
        forall|found: Found| #[trigger] call_ensures(locate, (reading,), Ok(found))
            ==> place_found(reading, found) == zone(reading.second() as int, reading.nano() as int),
    ensures
        out matches Ok(key) ==> placed_by(zone, key) && (key is Instant) == zoned && (key is Local) == !zoned,
        out matches Err(refusal) ==> !zoned && call_ensures(locate, (reading,), Err(refusal)),
))]
pub(super) fn timestamp<E, F: FnOnce(Instant) -> Result<Found, E>>(
    reading: Instant, zoned: bool, locate: F,
) -> Result<OrderKey<'static>, E> {
    if zoned { return Ok(OrderKey::Instant(reading)); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(zone) }
    let placed = local(reading, locate);
    match placed {
        Ok(local) => Ok(OrderKey::Local(local)),
        Err(refusal) => Err(refusal),
    }
}

/// The key of a day outside UTC: the reading of its midnight. It resolves to the first instant of the day, which is the
/// transition where the zone skipped the midnight.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(zone): Ghost<Zone>
    requires
        call_requires(locate, (midnight,)),
        forall|found: Found| #[trigger] call_ensures(locate, (midnight,), Ok(found))
            ==> place_found(midnight, found) == zone(midnight.second() as int, midnight.nano() as int),
    ensures
        out matches Ok(key) ==> placed_by(zone, key) && key is Local,
        out matches Err(refusal) ==> call_ensures(locate, (midnight,), Err(refusal)),
))]
pub(super) fn midnight<E, F: FnOnce(Instant) -> Result<Found, E>>(midnight: Instant, locate: F) -> Result<OrderKey<'static>, E> {
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(zone) }
    let placed = local(midnight, locate);
    match placed {
        Ok(local) => {
            let first = match local.skipped_at { Some(transition) => transition, None => local.instant };
            let day = LocalTime { reading: local.reading, instant: first, skipped_at: local.skipped_at };
            #[cfg(verus_keep_ghost)]
            proof! {
                local.shows_its_parts();
                day.shows_its_parts();
            }
            Ok(OrderKey::Local(day))
        }
        Err(refusal) => Err(refusal),
    }
}

/// The key of a day in UTC.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(zone): Ghost<Zone>
    requires is_utc(zone),
    ensures placed_by(zone, out), out == OrderKey::Day(day),
))]
pub(super) fn utc_day(day: i64) -> OrderKey<'static> {
    #[cfg(verus_keep_ghost)]
    proof! { assert(Some(zone(day * 86_400, 0)) == place_of(OrderKey::Day(day))); }
    OrderKey::Day(day)
}
