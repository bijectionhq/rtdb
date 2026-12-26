//! Which reader a bound parameter gets, how a timestamp states its zone, and which numbers fit their column.
//!
//! `verification/verus/w26_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::PgType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Plain {
    Bytes,
    Real,
    Double,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Clock {
    Date,
    Time,
    Timestamp,
    ZonedTimestamp,
    Duration,
}

/// Who reads a parameter into an array of one row.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reader {
    /// A value whose text differs from the one of a cast.
    Text(Plain),
    Clock(Clock),
    Uuid,
    Interval,
    Period,
    /// The value goes the common way, over `Value`.
    Common,
}

/// How a timestamp comes by its zone.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Stamp {
    Unzoned,
    /// A binary timestamp counts from an epoch in UTC.
    Utc,
    /// The text names its zone.
    Named,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The days that a column of 32 bits holds.
pub open spec fn fits_column(day: i64) -> bool {
    -2_147_483_648 <= day <= 2_147_483_647
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ty is Date <==> out == Some(Clock::Date),
        ty is Time <==> out == Some(Clock::Time),
        ty is Timestamp <==> out == Some(Clock::Timestamp),
        ty is TimestampTz <==> out == Some(Clock::ZonedTimestamp),
        (ty is Duration && text) <==> out == Some(Clock::Duration),
))]
pub(crate) fn clock_of(ty: PgType, text: bool) -> Option<Clock> {
    match ty {
        PgType::Date => Some(Clock::Date),
        PgType::Time => Some(Clock::Time),
        PgType::Timestamp => Some(Clock::Timestamp),
        PgType::TimestampTz => Some(Clock::ZonedTimestamp),
        PgType::Duration => if text { Some(Clock::Duration) } else { None },
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (text && ty is Bytes) <==> out == Some(Plain::Bytes),
        (text && ty is Float4) <==> out == Some(Plain::Real),
        (text && ty is Float8) <==> out == Some(Plain::Double),
))]
pub(crate) fn plain_of(ty: PgType, text: bool) -> Option<Plain> {
    if !text {
        return None;
    }
    match ty {
        PgType::Bytes => Some(Plain::Bytes),
        PgType::Float4 => Some(Plain::Real),
        PgType::Float8 => Some(Plain::Double),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Uuid <==> ty is Uuid,
        out is Interval <==> ty is Interval,
        out is Period <==> ty is TsTzRange,
        out is Text <==> text && (ty is Bytes || ty is Float4 || ty is Float8),
        out is Clock <==> ty is Date || ty is Time || ty is Timestamp || ty is TimestampTz || (ty is Duration && text),
        out matches Reader::Text(plain) ==> {
            &&& plain is Bytes <==> ty is Bytes
            &&& plain is Real <==> ty is Float4
            &&& plain is Double <==> ty is Float8
        },
        out matches Reader::Clock(clock) ==> {
            &&& clock is Date <==> ty is Date
            &&& clock is Time <==> ty is Time
            &&& clock is Timestamp <==> ty is Timestamp
            &&& clock is ZonedTimestamp <==> ty is TimestampTz
            &&& clock is Duration <==> ty is Duration
        },
))]
pub(crate) fn reader_of(ty: PgType, text: bool) -> Reader {
    if let Some(plain) = plain_of(ty, text) {
        return Reader::Text(plain);
    }
    if let Some(clock) = clock_of(ty, text) {
        return Reader::Clock(clock);
    }
    match ty {
        PgType::Uuid => Reader::Uuid,
        PgType::Interval => Reader::Interval,
        PgType::TsTzRange => Reader::Period,
        _ => Reader::Common,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unzoned <==> !zoned,
        out is Utc <==> zoned && !text,
        out is Named <==> zoned && text,
))]
pub(crate) fn stamp_of(zoned: bool, text: bool) -> Stamp {
    if !zoned {
        Stamp::Unzoned
    } else if text {
        Stamp::Named
    } else {
        Stamp::Utc
    }
}

/// The day of a date in the 32 bits of its column, or none where they do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> fits_column(day),
        out matches Some(held) ==> held as int == day as int,
))]
pub(crate) fn column_day(day: i64) -> Option<i32> {
    if day < -2_147_483_648 || day > 2_147_483_647 { None } else { Some(day as i32) }
}

/// A number that its text did not lose.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lost ==> out is None,
        !lost ==> out == Some(number),
))]
pub(crate) fn unless_lost<T>(lost: bool, number: T) -> Option<T> {
    if lost { None } else { Some(number) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn each_type_gets_its_reader_in_its_format() {
    assert!(matches!(reader_of(PgType::Bytes, true), Reader::Text(Plain::Bytes)));
    assert!(matches!(reader_of(PgType::Bytes, false), Reader::Common));
    assert!(matches!(reader_of(PgType::Duration, true), Reader::Clock(Clock::Duration)));
    assert!(matches!(reader_of(PgType::Duration, false), Reader::Common));
    assert!(matches!(reader_of(PgType::TimestampTz, false), Reader::Clock(Clock::ZonedTimestamp)));
    assert!(matches!(reader_of(PgType::TsTzRange, false), Reader::Period));
    assert!(matches!(reader_of(PgType::Int8, true), Reader::Common));
    assert_eq!(column_day(i64::from(i32::MIN)), Some(i32::MIN));
    assert_eq!(column_day(i64::from(i32::MAX) + 1), None);
}
