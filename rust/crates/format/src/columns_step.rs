//! The numbers that column metadata stores for scalar types, and which types a nullable or a union column may hold.
//!
//! `verification/verus/w21_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::{IntervalUnit, ScalarType, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A type that its number alone names.
pub enum Simple {
    Nothing,
    Null,
    Scalar(ScalarType),
}

/// What column metadata records of a scalar type.
pub enum Stored<'a> {
    Simple(i32),
    FixedSizeBinary(i32),
    Decimal { precision: i32, scale: i32, bit_width: i32 },
    Timestamp { unit: i32, timezone: &'a Option<String> },
    Date(i32),
    Time { unit: i32, bit_width: i32 },
    Duration(i32),
    Interval(i32),
}

/// Why column metadata has no form for a scalar type.
pub enum Unstored {
    Unsigned,
    HalfFloat,
}

/// What a nullable or a union column asks of a type inside it.
pub enum Shape {
    Null,
    Monomorphic,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn unit_number(unit: TimeUnit) -> i32 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

pub open spec fn unit_at(tag: i32) -> Option<TimeUnit> {
    if tag == 0 { Some(TimeUnit::Second) }
    else if tag == 1 { Some(TimeUnit::Millisecond) }
    else if tag == 2 { Some(TimeUnit::Microsecond) }
    else if tag == 3 { Some(TimeUnit::Nanosecond) }
    else { None }
}

pub open spec fn interval_number(unit: IntervalUnit) -> i32 {
    match unit {
        IntervalUnit::YearMonth => 0,
        IntervalUnit::DayTime => 1,
        IntervalUnit::MonthDayNano => 2,
    }
}

pub open spec fn interval_at(tag: i32) -> Option<ScalarType> {
    if tag == 0 { Some(ScalarType::Interval(IntervalUnit::YearMonth)) }
    else if tag == 1 { Some(ScalarType::Interval(IntervalUnit::DayTime)) }
    else if tag == 2 { Some(ScalarType::Interval(IntervalUnit::MonthDayNano)) }
    else if tag == 3 { Some(ScalarType::IntervalMonthDayMicro) }
    else { None }
}

pub open spec fn date_at(tag: i32) -> Option<ScalarType> {
    if tag == 0 { Some(ScalarType::DateDay) }
    else if tag == 1 { Some(ScalarType::DateMilli) }
    else { None }
}

/// 12 was the number of a type that is gone.
pub open spec fn simple_at(tag: i32) -> Option<Simple> {
    if tag == 0 { Some(Simple::Nothing) }
    else if tag == 1 { Some(Simple::Null) }
    else if tag == 2 { Some(Simple::Scalar(ScalarType::Bool)) }
    else if tag == 3 { Some(Simple::Scalar(ScalarType::I8)) }
    else if tag == 4 { Some(Simple::Scalar(ScalarType::I16)) }
    else if tag == 5 { Some(Simple::Scalar(ScalarType::I32)) }
    else if tag == 6 { Some(Simple::Scalar(ScalarType::I64)) }
    else if tag == 7 { Some(Simple::Scalar(ScalarType::F32)) }
    else if tag == 8 { Some(Simple::Scalar(ScalarType::F64)) }
    else if tag == 9 { Some(Simple::Scalar(ScalarType::Utf8)) }
    else if tag == 10 { Some(Simple::Scalar(ScalarType::Binary)) }
    else if tag == 11 { Some(Simple::Scalar(ScalarType::Keyword)) }
    else if tag == 13 { Some(Simple::Scalar(ScalarType::Uri)) }
    else if tag == 14 { Some(Simple::Scalar(ScalarType::Uuid)) }
    else if tag == 15 { Some(Simple::Scalar(ScalarType::Oid)) }
    else if tag == 16 { Some(Simple::Scalar(ScalarType::RegClass)) }
    else if tag == 17 { Some(Simple::Scalar(ScalarType::RegProc)) }
    else { None }
}

pub open spec fn stored_form<'a>(value: &'a ScalarType) -> Result<Stored<'a>, Unstored> {
    match value {
        ScalarType::Bool => Ok(Stored::Simple(2)),
        ScalarType::I8 => Ok(Stored::Simple(3)),
        ScalarType::I16 => Ok(Stored::Simple(4)),
        ScalarType::I32 => Ok(Stored::Simple(5)),
        ScalarType::I64 => Ok(Stored::Simple(6)),
        ScalarType::F32 => Ok(Stored::Simple(7)),
        ScalarType::F64 => Ok(Stored::Simple(8)),
        ScalarType::Utf8 => Ok(Stored::Simple(9)),
        ScalarType::Binary => Ok(Stored::Simple(10)),
        ScalarType::Keyword => Ok(Stored::Simple(11)),
        ScalarType::Uri => Ok(Stored::Simple(13)),
        ScalarType::Uuid => Ok(Stored::Simple(14)),
        ScalarType::Oid => Ok(Stored::Simple(15)),
        ScalarType::RegClass => Ok(Stored::Simple(16)),
        ScalarType::RegProc => Ok(Stored::Simple(17)),
        ScalarType::FixedSizeBinary(width) => Ok(Stored::FixedSizeBinary(*width)),
        ScalarType::Decimal { precision, scale, bit_width } =>
            Ok(Stored::Decimal { precision: *precision, scale: *scale, bit_width: *bit_width as i32 }),
        ScalarType::Timestamp { unit, timezone } => Ok(Stored::Timestamp { unit: unit_number(*unit), timezone }),
        ScalarType::DateDay => Ok(Stored::Date(0)),
        ScalarType::DateMilli => Ok(Stored::Date(1)),
        ScalarType::Time { unit, bit_width } => Ok(Stored::Time { unit: unit_number(*unit), bit_width: *bit_width as i32 }),
        ScalarType::Duration(unit) => Ok(Stored::Duration(unit_number(*unit))),
        ScalarType::Interval(unit) => Ok(Stored::Interval(interval_number(*unit))),
        ScalarType::IntervalMonthDayMicro => Ok(Stored::Interval(3)),
        ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64 => Err(Unstored::Unsigned),
        ScalarType::F16 => Err(Unstored::HalfFloat),
    }
}

}

/// The type that a number alone names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == simple_at(tag),
))]
pub(crate) fn simple_of(tag: i32) -> Option<Simple> {
    let value = match tag {
        0 => return Some(Simple::Nothing),
        1 => return Some(Simple::Null),
        2 => ScalarType::Bool,
        3 => ScalarType::I8,
        4 => ScalarType::I16,
        5 => ScalarType::I32,
        6 => ScalarType::I64,
        7 => ScalarType::F32,
        8 => ScalarType::F64,
        9 => ScalarType::Utf8,
        10 => ScalarType::Binary,
        11 => ScalarType::Keyword,
        13 => ScalarType::Uri,
        14 => ScalarType::Uuid,
        15 => ScalarType::Oid,
        16 => ScalarType::RegClass,
        17 => ScalarType::RegProc,
        _ => return None,
    };
    Some(Simple::Scalar(value))
}

/// The date type under a number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == date_at(tag),
))]
pub(crate) fn date_of(tag: i32) -> Option<ScalarType> {
    match tag {
        0 => Some(ScalarType::DateDay),
        1 => Some(ScalarType::DateMilli),
        _ => None,
    }
}

/// The interval type under a number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == interval_at(tag),
))]
pub(crate) fn interval_of(tag: i32) -> Option<ScalarType> {
    match tag {
        0 => Some(ScalarType::Interval(IntervalUnit::YearMonth)),
        1 => Some(ScalarType::Interval(IntervalUnit::DayTime)),
        2 => Some(ScalarType::Interval(IntervalUnit::MonthDayNano)),
        3 => Some(ScalarType::IntervalMonthDayMicro),
        _ => None,
    }
}

/// The time unit under a number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unit_at(tag),
))]
pub(crate) fn unit_of(tag: i32) -> Option<TimeUnit> {
    match tag {
        0 => Some(TimeUnit::Second),
        1 => Some(TimeUnit::Millisecond),
        2 => Some(TimeUnit::Microsecond),
        3 => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

/// The number of a time unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unit_number(unit),
))]
pub(crate) fn unit_tag(unit: TimeUnit) -> i32 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// The number of an interval unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == interval_number(unit),
))]
pub(crate) fn interval_tag(unit: IntervalUnit) -> i32 {
    match unit {
        IntervalUnit::YearMonth => 0,
        IntervalUnit::DayTime => 1,
        IntervalUnit::MonthDayNano => 2,
    }
}

/// What is recorded of a scalar type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stored_form(value),
))]
pub(crate) fn stored(value: &ScalarType) -> Result<Stored<'_>, Unstored> {
    let tag = match value {
        ScalarType::Bool => 2,
        ScalarType::I8 => 3,
        ScalarType::I16 => 4,
        ScalarType::I32 => 5,
        ScalarType::I64 => 6,
        ScalarType::F32 => 7,
        ScalarType::F64 => 8,
        ScalarType::Utf8 => 9,
        ScalarType::Binary => 10,
        ScalarType::Keyword => 11,
        ScalarType::Uri => 13,
        ScalarType::Uuid => 14,
        ScalarType::Oid => 15,
        ScalarType::RegClass => 16,
        ScalarType::RegProc => 17,
        ScalarType::FixedSizeBinary(width) => return Ok(Stored::FixedSizeBinary(*width)),
        ScalarType::Decimal { precision, scale, bit_width } =>
            return Ok(Stored::Decimal { precision: *precision, scale: *scale, bit_width: *bit_width as i32 }),
        ScalarType::Timestamp { unit, timezone } => return Ok(Stored::Timestamp { unit: unit_tag(*unit), timezone }),
        ScalarType::DateDay => return Ok(Stored::Date(0)),
        ScalarType::DateMilli => return Ok(Stored::Date(1)),
        ScalarType::Time { unit, bit_width } => return Ok(Stored::Time { unit: unit_tag(*unit), bit_width: *bit_width as i32 }),
        ScalarType::Duration(unit) => return Ok(Stored::Duration(unit_tag(*unit))),
        ScalarType::Interval(unit) => return Ok(Stored::Interval(interval_tag(*unit))),
        ScalarType::IntervalMonthDayMicro => return Ok(Stored::Interval(3)),
        ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64 => return Err(Unstored::Unsigned),
        ScalarType::F16 => return Err(Unstored::HalfFloat),
    };
    Ok(Stored::Simple(tag))
}

/// Whether a nullable column may hold a type. Null, a union and another nullable type already say that a value may be missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> shape is Monomorphic,
))]
pub(crate) fn nullable_holds(shape: Shape) -> bool {
    match shape {
        Shape::Monomorphic => true,
        Shape::Null | Shape::Other => false,
    }
}

/// Whether a union may have a type as a leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(shape is Other),
))]
pub(crate) fn union_holds(shape: Shape) -> bool {
    match shape {
        Shape::Null | Shape::Monomorphic => true,
        Shape::Other => false,
    }
}
