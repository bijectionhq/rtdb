//! What the type of a column decides about its Arrow messages.
//!
//! The encoder asks which table of `Schema.fbs` states the type, and both writers ask how the body of a column is laid out.
//! Arrow's type is translated first ([`ColumnKind`]).

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::column_type::{ColumnKind, IntervalUnit, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::canonical_step::time_bit_width;

/// How the values of a column lie behind its validity bitmap.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum BodyWalk {
    Bits,
    /// Offsets of eight bytes if `wide`, else of four. They cut the rows of a child if `lists`, else bytes.
    Offsets { wide: bool, lists: bool },
    /// The rows lie in the children, each by a rule of its own.
    Nested,
    Fixed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Bits <==> kind is Boolean,
    out is Offsets <==> kind is Utf8 || kind is Binary || kind is List || kind is Map
        || kind is LargeUtf8 || kind is LargeBinary || kind is LargeList,
    out matches BodyWalk::Offsets { wide, lists } ==>
        (wide <==> kind is LargeUtf8 || kind is LargeBinary || kind is LargeList)
        && (lists <==> kind is List || kind is Map || kind is LargeList),
    out is Nested <==> kind is Null || kind is Struct || kind is FixedSizeList || kind is Union || kind is RunEnds,
))]
pub(crate) fn body_walk(kind: ColumnKind) -> BodyWalk {
    match kind {
        ColumnKind::Boolean => BodyWalk::Bits,
        ColumnKind::Utf8 | ColumnKind::Binary => BodyWalk::Offsets { wide: false, lists: false },
        ColumnKind::LargeUtf8 | ColumnKind::LargeBinary => BodyWalk::Offsets { wide: true, lists: false },
        ColumnKind::List | ColumnKind::Map { .. } => BodyWalk::Offsets { wide: false, lists: true },
        ColumnKind::LargeList => BodyWalk::Offsets { wide: true, lists: true },
        ColumnKind::Null | ColumnKind::Struct | ColumnKind::FixedSizeList(_) | ColumnKind::Union { .. }
            | ColumnKind::RunEnds(_) => BodyWalk::Nested,
        ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32 | ColumnKind::Int64
            | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32 | ColumnKind::UInt64
            | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64 | ColumnKind::Timestamp { .. }
            | ColumnKind::Date32 | ColumnKind::Date64 | ColumnKind::Time32(_) | ColumnKind::Time64(_)
            | ColumnKind::Duration(_) | ColumnKind::Interval(_) | ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..)
            | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..) | ColumnKind::FixedSizeBinary(_)
            | ColumnKind::BinaryView | ColumnKind::Utf8View | ColumnKind::ListView | ColumnKind::LargeListView
            | ColumnKind::Dictionary(_) => BodyWalk::Fixed,
    }
}

/// A number, by the fields of its table.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Number {
    Int { width: i32, signed: bool },
    Float { precision: i16 },
}

/// A time, by the fields of its table. The zone of a timestamp is a text and stays with Arrow's type.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Temporal {
    Date { unit: i16 },
    Time { unit: i16, width: i32 },
    Timestamp { unit: i16 },
    Duration { unit: i16 },
    Interval { unit: i16 },
}

/// A type with one parameter about the extent of its rows.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Extent {
    Bytes { width: i32 },
    List { size: i32 },
    Map { sorted: bool },
    Union { dense: bool },
}

/// The table of `Schema.fbs` that states a type.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Encoding {
    /// A table without fields, by its tag in the union `Type`.
    Bare(u8),
    Number(Number),
    Temporal(Temporal),
    Extent(Extent),
    /// The parameters stand in the metadata of the field.
    Decimal,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The tags of the tables without fields, from the union `Type` of `Schema.fbs`.
pub(crate) open spec fn bare_tag(kind: ColumnKind) -> Option<u8> {
    match kind {
        ColumnKind::Null => Some(1),
        ColumnKind::Binary => Some(4),
        ColumnKind::Utf8 => Some(5),
        ColumnKind::Boolean => Some(6),
        ColumnKind::List => Some(12),
        ColumnKind::Struct => Some(13),
        ColumnKind::LargeBinary => Some(19),
        ColumnKind::LargeUtf8 => Some(20),
        ColumnKind::LargeList => Some(21),
        ColumnKind::RunEnds(_) => Some(22),
        _ => None,
    }
}

/// The number that `TimeUnit` has in `Schema.fbs`.
pub(crate) open spec fn unit_of(unit: TimeUnit) -> i16 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// The number that `IntervalUnit` has in `Schema.fbs`.
pub(crate) open spec fn interval_of(unit: IntervalUnit) -> i16 {
    match unit {
        IntervalUnit::YearMonth => 0,
        IntervalUnit::DayTime => 1,
        IntervalUnit::MonthDayNano => 2,
    }
}

pub(crate) open spec fn number_of(kind: ColumnKind) -> Option<Number> {
    match kind {
        ColumnKind::Int8 => Some(Number::Int { width: 8, signed: true }),
        ColumnKind::Int16 => Some(Number::Int { width: 16, signed: true }),
        ColumnKind::Int32 => Some(Number::Int { width: 32, signed: true }),
        ColumnKind::Int64 => Some(Number::Int { width: 64, signed: true }),
        ColumnKind::UInt8 => Some(Number::Int { width: 8, signed: false }),
        ColumnKind::UInt16 => Some(Number::Int { width: 16, signed: false }),
        ColumnKind::UInt32 => Some(Number::Int { width: 32, signed: false }),
        ColumnKind::UInt64 => Some(Number::Int { width: 64, signed: false }),
        ColumnKind::Float16 => Some(Number::Float { precision: 0 }),
        ColumnKind::Float32 => Some(Number::Float { precision: 1 }),
        ColumnKind::Float64 => Some(Number::Float { precision: 2 }),
        _ => None,
    }
}

/// Days and milliseconds are the units 0 and 1 of a date. A time takes 32 bits down to milliseconds, and 64 below.
pub(crate) open spec fn temporal_of(kind: ColumnKind) -> Option<Temporal> {
    match kind {
        ColumnKind::Date32 => Some(Temporal::Date { unit: 0 }),
        ColumnKind::Date64 => Some(Temporal::Date { unit: 1 }),
        ColumnKind::Time32(unit) | ColumnKind::Time64(unit) => Some(Temporal::Time {
            unit: unit_of(unit),
            width: if unit is Second || unit is Millisecond { 32 } else { 64 },
        }),
        ColumnKind::Timestamp { unit, .. } => Some(Temporal::Timestamp { unit: unit_of(unit) }),
        ColumnKind::Duration(unit) => Some(Temporal::Duration { unit: unit_of(unit) }),
        ColumnKind::Interval(unit) => Some(Temporal::Interval { unit: interval_of(unit) }),
        _ => None,
    }
}

/// A width that the signed field of the format cannot state has no table.
pub(crate) open spec fn extent_of(kind: ColumnKind) -> Option<Extent> {
    match kind {
        ColumnKind::FixedSizeBinary(width) => if width <= i32::MAX { Some(Extent::Bytes { width: width as i32 }) } else { None },
        ColumnKind::FixedSizeList(size) => if size <= i32::MAX { Some(Extent::List { size: size as i32 }) } else { None },
        ColumnKind::Map { sorted } => Some(Extent::Map { sorted }),
        ColumnKind::Union { dense } => Some(Extent::Union { dense }),
        _ => None,
    }
}

pub(crate) open spec fn is_decimal(kind: ColumnKind) -> bool {
    kind is Decimal32 || kind is Decimal64 || kind is Decimal128 || kind is Decimal256
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> width <= i32::MAX,
    out matches Some(signed) ==> signed == width,
))]
pub(crate) fn signed_width(width: u32) -> Option<i32> {
    if width <= i32::MAX as u32 { Some(width as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unit_of(unit)))]
pub(crate) fn unit_number(unit: TimeUnit) -> i16 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == interval_of(unit)))]
pub(crate) fn interval_number(unit: IntervalUnit) -> i16 {
    match unit {
        IntervalUnit::YearMonth => 0,
        IntervalUnit::DayTime => 1,
        IntervalUnit::MonthDayNano => 2,
    }
}

/// The table that states a type, or none for views and dictionaries, which the canonical encoder leaves to Arrow's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(Encoding::Bare(tag)) ==> bare_tag(kind) == Some(tag),
    out matches Some(Encoding::Number(number)) ==> number_of(kind) == Some(number),
    out matches Some(Encoding::Temporal(temporal)) ==> temporal_of(kind) == Some(temporal),
    out matches Some(Encoding::Extent(extent)) ==> extent_of(kind) == Some(extent),
    out matches Some(Encoding::Decimal) ==> is_decimal(kind),
    out is None <==> bare_tag(kind) is None && number_of(kind) is None && temporal_of(kind) is None
        && extent_of(kind) is None && !is_decimal(kind),
))]
pub(crate) fn encoding(kind: ColumnKind) -> Option<Encoding> {
    match kind {
        ColumnKind::Null => Some(Encoding::Bare(1)),
        ColumnKind::Binary => Some(Encoding::Bare(4)),
        ColumnKind::Utf8 => Some(Encoding::Bare(5)),
        ColumnKind::Boolean => Some(Encoding::Bare(6)),
        ColumnKind::List => Some(Encoding::Bare(12)),
        ColumnKind::Struct => Some(Encoding::Bare(13)),
        ColumnKind::LargeBinary => Some(Encoding::Bare(19)),
        ColumnKind::LargeUtf8 => Some(Encoding::Bare(20)),
        ColumnKind::LargeList => Some(Encoding::Bare(21)),
        ColumnKind::RunEnds(_) => Some(Encoding::Bare(22)),
        ColumnKind::Int8 => Some(Encoding::Number(Number::Int { width: 8, signed: true })),
        ColumnKind::Int16 => Some(Encoding::Number(Number::Int { width: 16, signed: true })),
        ColumnKind::Int32 => Some(Encoding::Number(Number::Int { width: 32, signed: true })),
        ColumnKind::Int64 => Some(Encoding::Number(Number::Int { width: 64, signed: true })),
        ColumnKind::UInt8 => Some(Encoding::Number(Number::Int { width: 8, signed: false })),
        ColumnKind::UInt16 => Some(Encoding::Number(Number::Int { width: 16, signed: false })),
        ColumnKind::UInt32 => Some(Encoding::Number(Number::Int { width: 32, signed: false })),
        ColumnKind::UInt64 => Some(Encoding::Number(Number::Int { width: 64, signed: false })),
        ColumnKind::Float16 => Some(Encoding::Number(Number::Float { precision: 0 })),
        ColumnKind::Float32 => Some(Encoding::Number(Number::Float { precision: 1 })),
        ColumnKind::Float64 => Some(Encoding::Number(Number::Float { precision: 2 })),
        ColumnKind::Date32 => Some(Encoding::Temporal(Temporal::Date { unit: 0 })),
        ColumnKind::Date64 => Some(Encoding::Temporal(Temporal::Date { unit: 1 })),
        ColumnKind::Time32(unit) | ColumnKind::Time64(unit) => {
            let width = time_bit_width(matches!(unit, TimeUnit::Second | TimeUnit::Millisecond));
            Some(Encoding::Temporal(Temporal::Time { unit: unit_number(unit), width }))
        }
        ColumnKind::Timestamp { unit, .. } => Some(Encoding::Temporal(Temporal::Timestamp { unit: unit_number(unit) })),
        ColumnKind::Duration(unit) => Some(Encoding::Temporal(Temporal::Duration { unit: unit_number(unit) })),
        ColumnKind::Interval(unit) => Some(Encoding::Temporal(Temporal::Interval { unit: interval_number(unit) })),
        ColumnKind::FixedSizeBinary(width) => match signed_width(width) {
            Some(width) => Some(Encoding::Extent(Extent::Bytes { width })),
            None => None,
        },
        ColumnKind::FixedSizeList(size) => match signed_width(size) {
            Some(size) => Some(Encoding::Extent(Extent::List { size })),
            None => None,
        },
        ColumnKind::Map { sorted } => Some(Encoding::Extent(Extent::Map { sorted })),
        ColumnKind::Union { dense } => Some(Encoding::Extent(Extent::Union { dense })),
        ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..) | ColumnKind::Decimal128(..)
            | ColumnKind::Decimal256(..) => Some(Encoding::Decimal),
        ColumnKind::BinaryView | ColumnKind::Utf8View | ColumnKind::ListView | ColumnKind::LargeListView
            | ColumnKind::Dictionary(_) => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_arrow_ipc::{DateUnit, IntervalUnit as WireInterval, Precision, TimeUnit as WireUnit, Type};
    use rtdb_storage_encoding::column_type::{EndWidth, KeyWidth};

    use super::*;

    #[test]
    fn the_numbers_are_those_of_the_generated_schema() {
        let bare = [
            (ColumnKind::Null, Type::Null), (ColumnKind::Binary, Type::Binary), (ColumnKind::Utf8, Type::Utf8),
            (ColumnKind::Boolean, Type::Bool), (ColumnKind::List, Type::List), (ColumnKind::Struct, Type::Struct_),
            (ColumnKind::LargeBinary, Type::LargeBinary), (ColumnKind::LargeUtf8, Type::LargeUtf8),
            (ColumnKind::LargeList, Type::LargeList), (ColumnKind::RunEnds(EndWidth::Int32), Type::RunEndEncoded),
        ];
        for (kind, tag) in bare {
            assert!(matches!(encoding(kind), Some(Encoding::Bare(stated)) if stated == tag.0), "{kind:?}");
        }
        let floats = [(ColumnKind::Float16, Precision::HALF), (ColumnKind::Float32, Precision::SINGLE), (ColumnKind::Float64, Precision::DOUBLE)];
        for (kind, stated) in floats {
            assert!(matches!(encoding(kind), Some(Encoding::Number(Number::Float { precision })) if precision == stated.0), "{kind:?}");
        }
        for (kind, stated) in [(ColumnKind::Date32, DateUnit::DAY), (ColumnKind::Date64, DateUnit::MILLISECOND)] {
            assert!(matches!(encoding(kind), Some(Encoding::Temporal(Temporal::Date { unit })) if unit == stated.0), "{kind:?}");
        }
        assert_eq!(
            [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond].map(unit_number),
            [WireUnit::SECOND, WireUnit::MILLISECOND, WireUnit::MICROSECOND, WireUnit::NANOSECOND].map(|unit| unit.0),
        );
        assert_eq!(
            [IntervalUnit::YearMonth, IntervalUnit::DayTime, IntervalUnit::MonthDayNano].map(interval_number),
            [WireInterval::YEAR_MONTH, WireInterval::DAY_TIME, WireInterval::MONTH_DAY_NANO].map(|unit| unit.0),
        );
    }

    #[test]
    fn views_dictionaries_and_unstatable_widths_have_no_table() {
        let kinds = [
            ColumnKind::BinaryView, ColumnKind::Utf8View, ColumnKind::ListView, ColumnKind::LargeListView,
            ColumnKind::Dictionary(KeyWidth::Int32), ColumnKind::FixedSizeBinary(1 << 31), ColumnKind::FixedSizeList(u32::MAX),
        ];
        for kind in kinds { assert!(encoding(kind).is_none(), "{kind:?}"); }
        assert_eq!(signed_width(i32::MAX as u32), Some(i32::MAX));
    }
}
