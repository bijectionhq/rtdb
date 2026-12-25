//! What a key of the total order is, which family it belongs to, and what it shows without being compared.
//!
//! `verification/verus/order_key` mounts this file.

#![allow(unexpected_cfgs)]

use super::local_time::{LocalTime, TimePlace};
#[cfg(verus_keep_ghost)]
use super::local_time::place_at;
use crate::instant_text::Instant;
use std::borrow::Cow;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// Binary64 with a mathematical total order compatible with exact integers and decimals:
/// `-inf < finite < +inf < NaN`, `-0.0 == +0.0`, and all `NaN`s are equal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TotalF64(pub(super) f64);

/// Signed two's-complement decimal coefficient, borrowing Arrow/Value storage without allocation when possible.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum DecimalCoeff<'a> {
    I128(i128),
    /// Big-endian two's-complement bytes (at least 1 byte; empty is treated as 0).
    Bytes(Cow<'a, [u8]>),
}

/// Structural order key: the sole total order over RTDB values.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum OrderKey<'a> {
    Null,
    Bool(bool),
    Int(i128),
    Decimal { unscaled: DecimalCoeff<'a>, scale: i32 },
    Float(TotalF64),
    Day(i64),
    Local(LocalTime),
    Instant(Instant),
    TimeNanos(i128),
    DurationNanos(i128),
    IntervalYearMonth(i32),
    IntervalDayNanos(i128),
    IntervalDayTime { days: i32, millis: i32 },
    IntervalMonthDayNano { months: i32, days: i32, nanos: i64 },
    Text(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
    Uuid([u8; 16]),
    Keyword(Cow<'a, str>),
    Uri(Cow<'a, str>),
    Oid(i32),
    RegClass(i32),
    RegProc(i32),
    TimestampTzRange { lower: i64, upper: i64 },
    List(Vec<OrderKey<'a>>),
    Set(Vec<OrderKey<'a>>),
    Map(Vec<(OrderKey<'a>, OrderKey<'a>)>),
    Struct(Vec<(Cow<'a, str>, OrderKey<'a>)>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number of a family. The families stand in the order of their numbers.
pub open spec fn rank_of(key: OrderKey<'_>) -> u8 {
    match key {
        OrderKey::Null => 0,
        OrderKey::Bool(_) => 1,
        OrderKey::Int(_) | OrderKey::Decimal { .. } | OrderKey::Float(_) => 2,
        OrderKey::Day(_) | OrderKey::Local(_) | OrderKey::Instant(_) => 3,
        OrderKey::TimeNanos(_) => 4,
        OrderKey::DurationNanos(_) => 5,
        OrderKey::IntervalYearMonth(_) => 6,
        OrderKey::IntervalDayNanos(_) => 7,
        OrderKey::IntervalDayTime { .. } => 8,
        OrderKey::IntervalMonthDayNano { .. } => 9,
        OrderKey::Text(_) => 10,
        OrderKey::Binary(_) => 11,
        OrderKey::Uuid(_) => 12,
        OrderKey::Keyword(_) => 13,
        OrderKey::Uri(_) => 14,
        OrderKey::Oid(_) => 15,
        OrderKey::RegClass(_) => 16,
        OrderKey::RegProc(_) => 17,
        OrderKey::TimestampTzRange { .. } => 18,
        OrderKey::List(_) => 20,
        OrderKey::Set(_) => 21,
        OrderKey::Map(_) => 22,
        OrderKey::Struct(_) => 23,
    }
}

pub open spec fn is_number(key: OrderKey<'_>) -> bool { key is Int || key is Decimal || key is Float }

pub open spec fn is_date(key: OrderKey<'_>) -> bool { key is Day || key is Local || key is Instant }

/// The pairs that the walk of two keys compares within their family.
pub open spec fn one_family(left: OrderKey<'_>, right: OrderKey<'_>) -> bool {
    ||| is_number(left) && is_number(right)
    ||| is_date(left) && is_date(right)
    ||| left is Null && right is Null
    ||| left is Bool && right is Bool
    ||| left is TimeNanos && right is TimeNanos
    ||| left is DurationNanos && right is DurationNanos
    ||| left is IntervalYearMonth && right is IntervalYearMonth
    ||| left is IntervalDayNanos && right is IntervalDayNanos
    ||| left is IntervalDayTime && right is IntervalDayTime
    ||| left is IntervalMonthDayNano && right is IntervalMonthDayNano
    ||| left is Text && right is Text
    ||| left is Binary && right is Binary
    ||| left is Uuid && right is Uuid
    ||| left is Keyword && right is Keyword
    ||| left is Uri && right is Uri
    ||| left is Oid && right is Oid
    ||| left is RegClass && right is RegClass
    ||| left is RegProc && right is RegProc
    ||| left is TimestampTzRange && right is TimestampTzRange
    ||| left is List && right is List
    ||| left is Set && right is Set
    ||| left is Map && right is Map
    ||| left is Struct && right is Struct
}

/// The bytes that SQL compares, for a key of any kind of byte buffer.
pub open spec fn buffer_of(key: OrderKey<'_>) -> Option<Seq<u8>> {
    match key {
        OrderKey::Text(text) => Some(encode_utf8(text@)),
        OrderKey::Keyword(text) => Some(encode_utf8(text@)),
        OrderKey::Binary(bytes) => Some(bytes@),
        OrderKey::Uuid(bytes) => Some(bytes@),
        _ => None,
    }
}

pub open spec fn place_of(key: OrderKey<'_>) -> Option<TimePlace> {
    match key {
        OrderKey::Day(day) => Some(TimePlace::At { seconds: (day * 86_400) as i128, nanos: 0 }),
        OrderKey::Local(local) => Some(local.placed_at()),
        OrderKey::Instant(instant) => Some(place_at(instant)),
        _ => None,
    }
}

pub open spec fn one_coefficient(left: DecimalCoeff<'_>, right: DecimalCoeff<'_>) -> bool {
    match (left, right) {
        (DecimalCoeff::I128(a), DecimalCoeff::I128(b)) => a == b,
        (DecimalCoeff::Bytes(a), DecimalCoeff::Bytes(b)) => a@ == b@,
        _ => false,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == text@))]
pub(super) fn text_of<'k>(text: &'k Cow<'_, str>) -> &'k str {
    match text {
        Cow::Borrowed(lent) => lent,
        Cow::Owned(own) => own.as_str(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
pub(super) fn bytes_of<'k>(bytes: &'k Cow<'_, [u8]>) -> &'k [u8] {
    match bytes {
        Cow::Borrowed(lent) => lent,
        Cow::Owned(own) => own.as_slice(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DecimalCoeff<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures one_coefficient(*self, out)))]
    pub fn as_borrowed(&self) -> DecimalCoeff<'_> {
        match self {
            Self::I128(v) => DecimalCoeff::I128(*v),
            Self::Bytes(b) => DecimalCoeff::Bytes(Cow::Borrowed(bytes_of(b))),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OrderKey<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Null)))]
    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }

    /// Coarse type-family rank used to order heterogeneous union keys consistently.
    /// Numeric variants share one rank (`2`); dates, local times and instants share one temporal rank (`3`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rank_of(*self)))]
    pub(super) const fn family_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int(_) | Self::Decimal { .. } | Self::Float(_) => 2,
            Self::Day(_) | Self::Local(_) | Self::Instant(_) => 3,
            Self::TimeNanos(_) => 4,
            Self::DurationNanos(_) => 5,
            Self::IntervalYearMonth(_) => 6,
            Self::IntervalDayNanos(_) => 7,
            Self::IntervalDayTime { .. } => 8,
            Self::IntervalMonthDayNano { .. } => 9,
            Self::Text(_) => 10,
            Self::Binary(_) => 11,
            Self::Uuid(_) => 12,
            Self::Keyword(_) => 13,
            Self::Uri(_) => 14,
            Self::Oid(_) => 15,
            Self::RegClass(_) => 16,
            Self::RegProc(_) => 17,
            Self::TimestampTzRange { .. } => 18,
            Self::List(_) => 20,
            Self::Set(_) => 21,
            Self::Map(_) => 22,
            Self::Struct(_) => 23,
        }
    }

    /// The bytes of a text, a keyword, a binary value or a UUID.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(bytes) => buffer_of(*self) == Some(bytes@),
        None => buffer_of(*self) is None,
    }))]
    pub(super) fn byte_buffer(&self) -> Option<&[u8]> {
        match self {
            Self::Text(text) | Self::Keyword(text) => Some(text_of(text).as_bytes()),
            Self::Binary(bytes) => Some(bytes_of(bytes)),
            Self::Uuid(bytes) => Some(bytes.as_slice()),
            _ => None,
        }
    }

    /// The normal form of a date or a time, and `None` for a key of any other family.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place_of(*self)))]
    pub fn time_place(&self) -> Option<TimePlace> {
        match self {
            Self::Day(day) => Some(TimePlace::of_day(*day)),
            Self::Local(local) => Some(local.place()),
            Self::Instant(instant) => Some(TimePlace::at(*instant)),
            _ => None,
        }
    }
}
