//! Field bounds and zone decisions of SQL temporal literals.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digits_only(bytes: Seq<u8>) -> bool { forall|i: int| 0 <= i < bytes.len() ==> 48 <= #[trigger] bytes[i] <= 57 }

pub open spec fn zoned_text(region: bool, offset: bool) -> bool { region || offset }
}

/// A timestamp has a zone where it writes a region or an offset.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> zoned_text(region, offset),
))]
pub(super) fn names_zone(region: bool, offset: bool) -> bool {
    region || offset
}

/// A cast to a zoned type needs a zone in the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (zoned && !has_zone),
))]
pub(super) fn misses_zone(zoned: bool, has_zone: bool) -> bool {
    zoned && !has_zone
}

/// An offset gives the instant, unless a bare date stands before a region.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (clock || !region),
))]
pub(super) fn offset_decides(clock: bool, region: bool) -> bool {
    clock || !region
}

/// The billionths of a second since the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == seconds as int * 1_000_000_000 + nanos as int,
))]
pub(super) fn unix_nanos(seconds: i64, nanos: u32) -> i128 {
    seconds as i128 * 1_000_000_000 + nanos as i128
}

/// The month and the day of a date have two digits each.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (month == 2 && day == 2),
))]
pub(super) fn date_sized(month: usize, day: usize) -> bool {
    month == 2 && day == 2
}

/// Where the name of a month stands in the year.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> 1 <= month <= 12,
        out matches Some(index) ==> index as int == month as int - 1,
))]
pub(super) fn month_index(month: u32) -> Option<usize> {
    if month >= 1 && month <= 12 { Some((month - 1) as usize) } else { None }
}

/// Some month has this day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 1 <= day <= 31,
))]
pub(super) fn day_possible(day: u32) -> bool {
    day >= 1 && day <= 31
}

/// This month has the day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (day <= last),
))]
pub(super) fn day_exists(day: u32, last: u32) -> bool {
    day <= last
}

/// The day that only a leap year has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (month == 2 && day == 29),
))]
pub(super) fn leap_day(month: u32, day: u32) -> bool {
    month == 2 && day == 29
}

/// A field of a TIME has one digit or two.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 1 <= length <= 2,
))]
pub(super) fn time_field_sized(length: usize) -> bool {
    length >= 1 && length <= 2
}

/// The offset of a TIME is a sign, an hour and a minute.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 6 && reads),
))]
pub(super) fn time_offset_admitted(length: usize, reads: bool) -> bool {
    length == 6 && reads
}

/// Every byte is an ASCII digit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> digits_only(bytes@),
))]
pub(super) fn all_digits(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> 48 <= #[trigger] bytes@[i] <= 57,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] < b'0' || bytes[at] > b'9' { return false; }
        at += 1;
    }
    true
}

/// The places that a fraction leaves out behind it. One of more than nine digits has none that count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> digits <= 9,
        out matches Some(places) ==> places as int + digits as int == 9,
))]
pub(super) fn fraction_scale(digits: usize) -> Option<u32> {
    if digits <= 9 { Some((9 - digits) as u32) } else { None }
}

/// The fields name a time within one day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (hours <= 23 && minutes <= 59 && seconds <= 59 && 0 <= nanos < 1_000_000_000),
))]
pub(super) fn time_in_day(hours: u32, minutes: u32, seconds: u32, nanos: i64) -> bool {
    hours <= 23 && minutes <= 59 && seconds <= 59 && nanos >= 0 && nanos < 1_000_000_000
}
