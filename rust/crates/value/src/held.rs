//! One value as contracts see it, without its members: its kind, its numbers bit for bit and its bytes.
//!
//! [`crate::value::Value::held`] makes it. Verus does not read `Value`, so that a head shows the value truly is read and
//! tested, not proved. Identity ([`crate::identity`]) and the operators of a row decide over it.

#![allow(unexpected_cfgs)]

use crate::logical::TimeUnit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One value without its members. A float is its bits, and a text its bytes.
#[derive(Clone, Copy)]
pub enum Held<'a> {
    Undefined,
    Null,
    Bool(bool),
    Signed { bits: u8, value: i64 },
    Unsigned { bits: u8, value: u64 },
    Float { bits: u8, word: u64 },
    Utf8(&'a [u8]),
    Keyword(&'a [u8]),
    Uri(&'a [u8]),
    Binary(&'a [u8]),
    FixedSizeBinary(&'a [u8]),
    Uuid(&'a [u8]),
    Decimal { coefficient: &'a [u8], precision: i32, scale: i32, bits: u16 },
    /// A calendar date before its admission, of days or of milliseconds.
    Date { day: i64, millis: bool },
    DateDay(i32),
    DateMilli(i64),
    Time { value: i64, unit: TimeUnit, bits: u8 },
    Timestamp { value: i64, unit: TimeUnit, zone: Option<&'a [u8]> },
    Duration { value: i64, unit: TimeUnit },
    IntervalYearMonth(i32),
    IntervalDayTime { days: i32, millis: i32 },
    IntervalMonthDayNano { months: i32, days: i32, nanos: i64 },
    IntervalMonthDayMicro { months: i32, days: i32, nanos: i64 },
    Oid(i32),
    RegClass(i32),
    RegProc(i32),
    TimestampTzRange { lower: i64, upper: i64 },
    List(u64),
    FixedSizeList(u64),
    Set(u64),
    Map { sorted: bool, entries: u64 },
    Struct(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A head with its bytes as a sequence: the value that a head is.
pub enum Shown {
    Undefined,
    Null,
    Bool(bool),
    Signed(u8, i64),
    Unsigned(u8, u64),
    Float(u8, u64),
    Utf8(Seq<u8>),
    Keyword(Seq<u8>),
    Uri(Seq<u8>),
    Binary(Seq<u8>),
    FixedSizeBinary(Seq<u8>),
    Uuid(Seq<u8>),
    Decimal(Seq<u8>, i32, i32, u16),
    Date(i64, bool),
    DateDay(i32),
    DateMilli(i64),
    Time(i64, TimeUnit, u8),
    Timestamp(i64, TimeUnit, Option<Seq<u8>>),
    Duration(i64, TimeUnit),
    IntervalYearMonth(i32),
    IntervalDayTime(i32, i32),
    IntervalMonthDayNano(i32, i32, i64),
    IntervalMonthDayMicro(i32, i32, i64),
    Oid(i32),
    RegClass(i32),
    RegProc(i32),
    TimestampTzRange(i64, i64),
    List(u64),
    FixedSizeList(u64),
    Set(u64),
    Map(bool, u64),
    Struct(u64),
}

pub open spec fn shown(held: Held<'_>) -> Shown {
    match held {
        Held::Undefined => Shown::Undefined,
        Held::Null => Shown::Null,
        Held::Bool(flag) => Shown::Bool(flag),
        Held::Signed { bits, value } => Shown::Signed(bits, value),
        Held::Unsigned { bits, value } => Shown::Unsigned(bits, value),
        Held::Float { bits, word } => Shown::Float(bits, word),
        Held::Utf8(text) => Shown::Utf8(text@),
        Held::Keyword(text) => Shown::Keyword(text@),
        Held::Uri(text) => Shown::Uri(text@),
        Held::Binary(bytes) => Shown::Binary(bytes@),
        Held::FixedSizeBinary(bytes) => Shown::FixedSizeBinary(bytes@),
        Held::Uuid(bytes) => Shown::Uuid(bytes@),
        Held::Decimal { coefficient, precision, scale, bits } => Shown::Decimal(coefficient@, precision, scale, bits),
        Held::Date { day, millis } => Shown::Date(day, millis),
        Held::DateDay(day) => Shown::DateDay(day),
        Held::DateMilli(millis) => Shown::DateMilli(millis),
        Held::Time { value, unit, bits } => Shown::Time(value, unit, bits),
        Held::Timestamp { value, unit, zone } => Shown::Timestamp(value, unit, match zone {
            Some(name) => Some(name@),
            None => None,
        }),
        Held::Duration { value, unit } => Shown::Duration(value, unit),
        Held::IntervalYearMonth(months) => Shown::IntervalYearMonth(months),
        Held::IntervalDayTime { days, millis } => Shown::IntervalDayTime(days, millis),
        Held::IntervalMonthDayNano { months, days, nanos } => Shown::IntervalMonthDayNano(months, days, nanos),
        Held::IntervalMonthDayMicro { months, days, nanos } => Shown::IntervalMonthDayMicro(months, days, nanos),
        Held::Oid(id) => Shown::Oid(id),
        Held::RegClass(id) => Shown::RegClass(id),
        Held::RegProc(id) => Shown::RegProc(id),
        Held::TimestampTzRange { lower, upper } => Shown::TimestampTzRange(lower, upper),
        Held::List(length) => Shown::List(length),
        Held::FixedSizeList(length) => Shown::FixedSizeList(length),
        Held::Set(length) => Shown::Set(length),
        Held::Map { sorted, entries } => Shown::Map(sorted, entries),
        Held::Struct(length) => Shown::Struct(length),
    }
}

}
