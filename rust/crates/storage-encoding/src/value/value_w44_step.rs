//! What a value head alone determines, without members or an owned zone name: its logical type, and whether it names a row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::value_step::fixed_width;
use crate::held::Held;
use crate::logical::{IntervalUnit, ScalarType as S};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn integer_width(bits: u8) -> bool {
    bits == 8 || bits == 16 || bits == 32 || bits == 64
}

pub(super) open spec fn integer(bits: u8, signed: bool) -> S {
    if signed {
        if bits == 8 { S::I8 } else if bits == 16 { S::I16 } else if bits == 32 { S::I32 } else { S::I64 }
    } else {
        if bits == 8 { S::U8 } else if bits == 16 { S::U16 } else if bits == 32 { S::U32 } else { S::U64 }
    }
}

pub(super) open spec fn plain(head: Held<'_>) -> bool {
    match head {
        Held::Signed { bits, .. } | Held::Unsigned { bits, .. } => integer_width(bits),
        Held::Float { bits, .. } => bits == 16 || bits == 32 || bits == 64,
        Held::Undefined | Held::Timestamp { .. } | Held::TimestampTzRange { .. }
        | Held::List(_) | Held::FixedSizeList(_) | Held::Set(_) | Held::Map { .. } | Held::Struct(_) => false,
        _ => true,
    }
}

pub(super) open spec fn scalar(head: Held<'_>) -> Option<S> {
    match head {
        Held::Signed { bits, .. } => Some(integer(bits, true)),
        Held::Unsigned { bits, .. } => Some(integer(bits, false)),
        Held::Float { bits, .. } => Some(if bits == 16 { S::F16 } else if bits == 32 { S::F32 } else { S::F64 }),
        Held::Bool(_) => Some(S::Bool),
        Held::Utf8(_) => Some(S::Utf8),
        Held::Binary(_) => Some(S::Binary),
        Held::FixedSizeBinary(bytes) => Some(S::FixedSizeBinary(
            if bytes@.len() > i32::MAX { i32::MAX } else { bytes@.len() as i32 }
        )),
        Held::Decimal { precision, scale, bits, .. } => Some(S::Decimal { precision, scale, bit_width: bits }),
        Held::Date { millis, .. } => Some(if millis { S::DateMilli } else { S::DateDay }),
        Held::DateDay(_) => Some(S::DateDay),
        Held::DateMilli(_) => Some(S::DateMilli),
        Held::Time { unit, bits, .. } => Some(S::Time { unit, bit_width: bits }),
        Held::Duration { unit, .. } => Some(S::Duration(unit)),
        Held::IntervalYearMonth(_) => Some(S::Interval(IntervalUnit::YearMonth)),
        Held::IntervalDayTime { .. } => Some(S::Interval(IntervalUnit::DayTime)),
        Held::IntervalMonthDayNano { .. } => Some(S::Interval(IntervalUnit::MonthDayNano)),
        Held::IntervalMonthDayMicro { .. } => Some(S::IntervalMonthDayMicro),
        Held::Keyword(_) => Some(S::Keyword),
        Held::Uuid(_) => Some(S::Uuid),
        Held::Uri(_) => Some(S::Uri),
        Held::Oid(_) => Some(S::Oid),
        Held::RegClass(_) => Some(S::RegClass),
        Held::RegProc(_) => Some(S::RegProc),
        Held::Undefined | Held::Null | Held::Timestamp { .. } | Held::TimestampTzRange { .. }
        | Held::List(_) | Held::FixedSizeList(_) | Held::Set(_) | Held::Map { .. } | Held::Struct(_) => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires integer_width(bits),
    ensures out == integer(bits, signed),
))]
fn integer_type(bits: u8, signed: bool) -> S {
    match bits {
        8 => if signed { S::I8 } else { S::U8 },
        16 => if signed { S::I16 } else { S::U16 },
        32 => if signed { S::I32 } else { S::U32 },
        _ => if signed { S::I64 } else { S::U64 },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain(head),
    ensures
        out == scalar(head),
        out is None <==> head is Null,
))]
pub(super) fn plain_scalar(head: Held<'_>) -> Option<S> {
    Some(match head {
        Held::Signed { bits, .. } => integer_type(bits, true),
        Held::Unsigned { bits, .. } => integer_type(bits, false),
        Held::Float { bits, .. } => match bits { 16 => S::F16, 32 => S::F32, _ => S::F64 },
        Held::Bool(_) => S::Bool,
        Held::Utf8(_) => S::Utf8,
        Held::Binary(_) => S::Binary,
        Held::FixedSizeBinary(bytes) => S::FixedSizeBinary(fixed_width(bytes.len())),
        Held::Decimal { precision, scale, bits, .. } => S::Decimal { precision, scale, bit_width: bits },
        Held::Date { millis: false, .. } | Held::DateDay(_) => S::DateDay,
        Held::Date { millis: true, .. } | Held::DateMilli(_) => S::DateMilli,
        Held::Time { unit, bits, .. } => S::Time { unit, bit_width: bits },
        Held::Duration { unit, .. } => S::Duration(unit),
        Held::IntervalYearMonth(_) => S::Interval(IntervalUnit::YearMonth),
        Held::IntervalDayTime { .. } => S::Interval(IntervalUnit::DayTime),
        Held::IntervalMonthDayNano { .. } => S::Interval(IntervalUnit::MonthDayNano),
        Held::IntervalMonthDayMicro { .. } => S::IntervalMonthDayMicro,
        Held::Keyword(_) => S::Keyword,
        Held::Uuid(_) => S::Uuid,
        Held::Uri(_) => S::Uri,
        Held::Oid(_) => S::Oid,
        Held::RegClass(_) => S::RegClass,
        Held::RegProc(_) => S::RegProc,
        Held::Undefined | Held::Null | Held::Timestamp { .. } | Held::TimestampTzRange { .. }
        | Held::List(_) | Held::FixedSizeList(_) | Held::Set(_) | Held::Map { .. } | Held::Struct(_) => return None,
    })
}

/// Whether a value of this head is an owned row ID: text, a keyword, a UUID, a signed integer or bytes of any length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> head is Utf8 || head is Keyword || head is Uuid || head is Signed || head is Binary,
))]
pub(super) fn names_owned_id(head: Held<'_>) -> bool {
    match head {
        Held::Utf8(_) | Held::Keyword(_) | Held::Uuid(_) | Held::Signed { .. } | Held::Binary(_) => true,
        Held::Undefined | Held::Null | Held::Bool(_) | Held::Unsigned { .. } | Held::Float { .. } | Held::Uri(_)
        | Held::FixedSizeBinary(_) | Held::Decimal { .. } | Held::Date { .. } | Held::DateDay(_) | Held::DateMilli(_)
        | Held::Time { .. } | Held::Timestamp { .. } | Held::Duration { .. } | Held::IntervalYearMonth(_)
        | Held::IntervalDayTime { .. } | Held::IntervalMonthDayNano { .. } | Held::IntervalMonthDayMicro { .. }
        | Held::Oid(_) | Held::RegClass(_) | Held::RegProc(_) | Held::TimestampTzRange { .. }
        | Held::List(_) | Held::FixedSizeList(_) | Held::Set(_) | Held::Map { .. } | Held::Struct(_) => false,
    }
}
