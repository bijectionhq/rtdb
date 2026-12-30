//! The types of a single value.
//!
//! `verification/verus/scalar_table` mounts this file.

#![allow(unexpected_cfgs)]

use crate::logical::TimeUnit;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum IntervalUnit { YearMonth, DayTime, MonthDayNano }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ScalarType {
    Bool,
    I8, I16, I32, I64,
    U8, U16, U32, U64,
    F16, F32, F64,
    Utf8, Binary, FixedSizeBinary(i32),
    Decimal { precision: i32, scale: i32, bit_width: u16 },
    DateDay, DateMilli,
    Time { unit: TimeUnit, bit_width: u8 },
    Timestamp { unit: TimeUnit, timezone: Option<String> },
    Duration(TimeUnit),
    Interval(IntervalUnit),
    IntervalMonthDayMicro,
    Keyword, Uuid, Uri, Oid, RegClass, RegProc,
}
