//! Decisions shared by SQL settings, wire settings and the memory budget of a held copy.
#![allow(unexpected_cfgs)]

use super::timeout_step;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unit { Micros, Millis, Seconds, Minutes, Hours, Days }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WireDuration { Invalid, Disabled, Enabled { seconds: u64, nanos: u32 } }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Path { Unchanged, Unnamed, Replace }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: session_admission = RTDB.Query.ExplicitSession.timeoutEnabled
pub(super) open spec fn timeout_enabled_spec(seconds: u64, nanos: u32) -> bool {
    seconds != 0 || nanos != 0
}

// lean-link: session_admission = RTDB.Query.ExplicitSession.sqlTimeout
pub(super) open spec fn enabled_micros_spec(micros: u64) -> Option<u64> {
    if micros > 0 { Some(micros) } else { None }
}

// lean-link: session_admission = RTDB.Query.ExplicitSession.durationAllowed
pub(super) open spec fn duration_allowed(seconds: int, nanos: int) -> bool {
    seconds >= 0 && nanos >= 0 && nanos < 1000000000
}

pub(super) open spec fn scale(unit: Unit) -> int {
    match unit {
        Unit::Micros => 1,
        Unit::Millis => 1000,
        Unit::Seconds => 1000000,
        Unit::Minutes => 60000000,
        Unit::Hours => 3600000000,
        Unit::Days => 86400000000,
    }
}

pub(super) open spec fn largest(micros: int) -> Unit {
    if micros % 86400000000 == 0 { Unit::Days }
    else if micros % 3600000000 == 0 { Unit::Hours }
    else if micros % 60000000 == 0 { Unit::Minutes }
    else if micros % 1000000 == 0 { Unit::Seconds }
    else if micros % 1000 == 0 { Unit::Millis }
    else { Unit::Micros }
}

pub(super) open spec fn fixed_size(database: usize, zone: usize, app: Option<usize>) -> int {
    512 + database + 64 + zone + 64 + (match app { Some(cap) => cap + 64, None => 0int })
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == scale(unit), out > 0))]
pub(super) fn micros_per_unit(unit: Unit) -> u64 {
    match unit {
        Unit::Micros => 1,
        Unit::Millis => 1_000,
        Unit::Seconds => 1_000_000,
        Unit::Minutes => 60_000_000,
        Unit::Hours => 3_600_000_000,
        Unit::Days => 86_400_000_000,
    }
}

/// The name of `unit` among those of all units, from the smallest to the largest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match unit {
        Unit::Micros => micros,
        Unit::Millis => millis,
        Unit::Seconds => seconds,
        Unit::Minutes => minutes,
        Unit::Hours => hours,
        Unit::Days => days,
    },
))]
pub(super) fn named_unit<T>(unit: Unit, micros: T, millis: T, seconds: T, minutes: T, hours: T, days: T) -> T {
    match unit {
        Unit::Micros => micros,
        Unit::Millis => millis,
        Unit::Seconds => seconds,
        Unit::Minutes => minutes,
        Unit::Hours => hours,
        Unit::Days => days,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (number as int) * scale(unit) > u64::MAX,
    out matches Some(value) ==> value == (number as int) * scale(unit),
))]
pub(super) fn timeout_micros(number: u64, unit: Unit) -> Option<u64> {
    timeout_step::scaled_micros(number, micros_per_unit(unit))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == enabled_micros_spec(micros),
    out is None <==> micros == 0,
    micros > 0 ==> out == Some(micros),
))]
pub(super) fn enabled_micros(micros: u64) -> Option<u64> {
    if micros == 0 { None } else { Some(micros) }
}

/// A unit can be shown only when no fraction would be discarded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (micros as int) % scale(unit) == 0,
    out matches Some(number) ==> number == (micros as int) / scale(unit),
))]
pub(super) fn whole_micros(micros: u128, unit: Unit) -> Option<u128> {
    let size = micros_per_unit(unit) as u128;
    if micros % size == 0 { Some(micros / size) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 == largest(micros as int),
    out.0 == (micros as int) / scale(out.1),
))]
pub(super) fn shown_timeout(micros: u128) -> (u128, Unit) {
    if let Some(n) = whole_micros(micros, Unit::Days) { return (n, Unit::Days); }
    if let Some(n) = whole_micros(micros, Unit::Hours) { return (n, Unit::Hours); }
    if let Some(n) = whole_micros(micros, Unit::Minutes) { return (n, Unit::Minutes); }
    if let Some(n) = whole_micros(micros, Unit::Seconds) { return (n, Unit::Seconds); }
    if let Some(n) = whole_micros(micros, Unit::Millis) { return (n, Unit::Millis); }
    (micros, Unit::Micros)
}

/// Only an exactly zero duration disables the timer, including when a session opens.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == timeout_enabled_spec(seconds, nanos),
    !out <==> seconds == 0 && nanos == 0,
))]
pub(super) fn timeout_enabled(seconds: u64, nanos: u32) -> bool {
    seconds > 0 || nanos > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Invalid <==> !duration_allowed(seconds as int, nanos as int),
    out is Invalid <==> seconds < 0 || nanos < 0 || nanos >= 1_000_000_000,
    out is Disabled <==> seconds == 0 && nanos == 0,
    out is Enabled ==> out == (WireDuration::Enabled { seconds: seconds as u64, nanos: nanos as u32 }),
))]
pub(super) fn wire_duration(seconds: i64, nanos: i32) -> WireDuration {
    match timeout_step::wire_timeout(seconds, nanos) {
        None => WireDuration::Invalid,
        Some((seconds, nanos)) => {
            if timeout_enabled(seconds, nanos) { WireDuration::Enabled { seconds, nanos } }
            else { WireDuration::Disabled }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unchanged <==> count == 0,
    out is Unnamed <==> count > 0 && has_empty,
    out is Replace <==> count > 0 && !has_empty,
))]
pub(super) fn path_given(count: usize, has_empty: bool) -> Path {
    if count == 0 { Path::Unchanged } else if has_empty { Path::Unnamed } else { Path::Replace }
}

/// A lone quote is not a pair. Only matching ASCII quotes can move the byte boundaries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= out.1 <= len,
    len >= 2 && first && last ==> out.0 == 1 && out.1 + 1 == len,
    len < 2 || !first || !last ==> out == (0usize, len),
))]
pub(super) fn name_span(len: usize, first: bool, last: bool) -> (usize, usize) {
    if len >= 2 && first && last { (1, len - 1) } else { (0, len) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> identity && !none && !default_value))]
pub(super) fn asks_other_rights(identity: bool, none: bool, default_value: bool) -> bool {
    identity && !(none || default_value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> bytes + capacity + 64 > usize::MAX,
    out matches Some(total) ==> total == bytes + capacity + 64,
))]
pub(super) fn with_text(bytes: usize, capacity: usize) -> Option<usize> {
    match bytes.checked_add(capacity) {
        Some(total) => total.checked_add(64),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> fixed_size(database, zone, app) > usize::MAX,
    out matches Some(total) ==> total == fixed_size(database, zone, app),
))]
pub(super) fn fixed_bytes(database: usize, zone: usize, app: Option<usize>) -> Option<usize> {
    let base = match with_text(512, database) { Some(bytes) => bytes, None => return None };
    let both = match with_text(base, zone) { Some(bytes) => bytes, None => return None };
    match app {
        Some(capacity) => with_text(both, capacity),
        None => Some(both),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> bytes + name + value + 384 > usize::MAX,
    out matches Some(total) ==> total == bytes + name + value + 384,
))]
pub(super) fn with_guc(bytes: usize, name: usize, value: usize) -> Option<usize> {
    let named = match with_text(bytes, name) { Some(total) => total, None => return None };
    let pair = match with_text(named, value) { Some(total) => total, None => return None };
    pair.checked_add(256)
}
