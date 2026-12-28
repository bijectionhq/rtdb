//! How the key of a date or a timestamp takes its place from the zone that answers.
//!
//! Two keys that show one reading stand at one place only where one zone placed both, and a reading keeps its place among
//! instants only then. So each constructor says from whose offsets its key has its place ([`placed_by`]). The laws in
//! `date_order` rest on it.

#![allow(unexpected_cfgs)]

#[path = "placed/placed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed_step;

use super::{key::OrderKey, local_time::LocalTime};
use {rtdb_value::error::Result, crate::{instant_text::Instant, zone::overflow}};
#[cfg(verus_keep_ghost)]
use crate::zone::{Zone, resolves, whole};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The offset at which a zone resolves a reading, and the change of the zone that skipped it.
pub(super) type Found = (i32, Option<i64>);

#[cfg(verus_keep_ghost)]
verus! {

/// `local` stands where its reading resolves: at `offset`, or just before the change that skipped it.
pub open spec fn shows(zone: Zone, local: LocalTime, offset: int, skipped: Option<int>) -> bool {
    &&& resolves(zone, local.shown().second() as int, offset, skipped)
    &&& match skipped {
        None => local.skipped() is None && local.resolved().second() == local.shown().second() - offset
            && local.resolved().nano() == local.shown().nano(),
        Some(second) => local.skipped() matches Some(change) && change.second() == second && change.nano() == 0,
    }
}

/// The zone is UTC, or as good as it.
pub open spec fn is_utc(zone: Zone) -> bool { forall|at: int| #[trigger] zone(at) == 0 }

pub open spec fn placed_by(zone: Zone, key: OrderKey<'_>) -> bool {
    match key {
        OrderKey::Local(local) => exists|offset: int, skipped: Option<int>| #[trigger] shows(zone, local, offset, skipped),
        OrderKey::Day(_) => is_utc(zone),
        _ => true,
    }
}

/// Every successful answer of this locator at this reading agrees with the zone.
pub(super) open spec fn locates<F: FnOnce(Instant) -> Result<Found>>(locate: F, reading: Instant, zone: Zone) -> bool {
    forall|found: Found| #[trigger] call_ensures(locate, (reading,), Ok(found))
        ==> resolves(zone, reading.second() as int, found.0 as int, whole(found.1))
}

} // verus!

/// `reading` at the place that `locate` finds for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(locate, (reading,)),
    ensures
        out matches Ok(local) ==> local.shown() == reading,
        forall|zone: Zone| #[trigger] locates(locate, reading, zone) ==>
            (out matches Ok(local) ==> placed_by(zone, OrderKey::Local(local))),
))]
fn local<F: FnOnce(Instant) -> Result<Found>>(reading: Instant, locate: F) -> Result<LocalTime> {
    let (offset, skipped) = match locate(reading) { Ok(found) => found, Err(refusal) => return Err(refusal) };
    let Some(second) = placed_step::resolved_second(reading.seconds(), offset) else { return Err(overflow()); };
    let skipped_at = match skipped { Some(change) => Some(Instant::whole(change)), None => None };
    let local = LocalTime { reading, instant: reading.at_second(second), skipped_at };
    #[cfg(verus_keep_ghost)]
    proof! {
        local.shows_its_parts();
        assert forall|zone: Zone| #[trigger] locates(locate, reading, zone)
            implies placed_by(zone, OrderKey::Local(local)) by {
            assert(call_ensures(locate, (reading,), Ok((offset, skipped))));
            assert(shows(zone, local, offset as int, whole(skipped)));
        }
    }
    Ok(local)
}

/// The key of a timestamp: an instant where it has a zone of its own, and otherwise its reading at the located offset.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(locate, (reading,)),
    ensures
        zoned ==> out == Ok(OrderKey::Instant(reading)),
        !zoned ==> (out matches Ok(key) ==> (key matches OrderKey::Local(local) && local.shown() == reading)),
        forall|zone: Zone| #[trigger] locates(locate, reading, zone) ==> (out matches Ok(key) ==> placed_by(zone, key)),
))]
pub(super) fn timestamp<F: FnOnce(Instant) -> Result<Found>>(reading: Instant, zoned: bool, locate: F) -> Result<OrderKey<'static>> {
    if zoned { return Ok(OrderKey::Instant(reading)); }
    let placed = local(reading, locate);
    match placed {
        Ok(local) => Ok(OrderKey::Local(local)),
        Err(refusal) => Err(refusal),
    }
}

/// The key of a day outside UTC: the reading of its midnight. It resolves to the first instant of the day, which is the
/// change where the zone skipped the midnight.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(locate, (midnight,)),
    ensures
        out matches Ok(key) ==> (key matches OrderKey::Local(local) && local.shown() == midnight
            && (local.skipped() matches Some(change) ==> local.resolved() == change)),
        forall|zone: Zone| #[trigger] locates(locate, midnight, zone) ==> (out matches Ok(key) ==> placed_by(zone, key)),
))]
pub(super) fn midnight<F: FnOnce(Instant) -> Result<Found>>(midnight: Instant, locate: F) -> Result<OrderKey<'static>> {
    let placed = local(midnight, locate);
    let local = match placed { Ok(local) => local, Err(refusal) => return Err(refusal) };
    let first = placed_step::first_moment(local.skipped_at, local.instant);
    let day = LocalTime { reading: local.reading, instant: first, skipped_at: local.skipped_at };
    #[cfg(verus_keep_ghost)]
    proof! {
        local.shows_its_parts();
        day.shows_its_parts();
        assert forall|zone: Zone| #[trigger] locates(locate, midnight, zone)
            implies placed_by(zone, OrderKey::Local(day)) by {
            assert(placed_by(zone, OrderKey::Local(local)));
            let (offset, skipped) = choose|offset: int, skipped: Option<int>| #[trigger] shows(zone, local, offset, skipped);
            assert(shows(zone, day, offset, skipped));
        }
    }
    Ok(OrderKey::Local(day))
}

/// The key of a day in UTC.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == OrderKey::Day(day), forall|zone: Zone| #[trigger] is_utc(zone) ==> placed_by(zone, out),
))]
pub(super) fn utc_day(day: i64) -> OrderKey<'static> { OrderKey::Day(day) }
