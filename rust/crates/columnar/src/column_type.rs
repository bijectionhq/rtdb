//! The type of a column, as every rule about columns sees it.
//!
//! [`ColumnKind::of`] translates Arrow's `DataType` once, with an arm for each type. A type that no column has is refused: a
//! dictionary whose keys are no integers, run ends of another width, a negative size. The rules then decide over the types
//! here, which a contract can name. The Verus areas `column_shape`, `event_page_rules`, `event_columns`, `cell_copies` and
//! `schema_text` mount this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum TimeUnit { Second, Millisecond, Microsecond, Nanosecond }

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum IntervalUnit { YearMonth, DayTime, MonthDayNano }

/// The keys of a dictionary.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum KeyWidth { Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64 }

/// The numbers that say where a run ends.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum EndWidth { Int16, Int32, Int64 }

/// A type without its children and without the name of a time zone.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub enum ColumnKind {
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float16,
    Float32,
    Float64,
    Timestamp { unit: TimeUnit, zoned: bool },
    Date32,
    Date64,
    Time32(TimeUnit),
    Time64(TimeUnit),
    Duration(TimeUnit),
    Interval(IntervalUnit),
    Binary,
    FixedSizeBinary(u32),
    LargeBinary,
    BinaryView,
    Utf8,
    LargeUtf8,
    Utf8View,
    List,
    ListView,
    FixedSizeList(u32),
    LargeList,
    LargeListView,
    Struct,
    Union { dense: bool },
    Dictionary(KeyWidth),
    Decimal32(u8, i8),
    Decimal64(u8, i8),
    Decimal128(u8, i8),
    Decimal256(u8, i8),
    Map { sorted: bool },
    RunEnds(EndWidth),
}

#[cfg(not(verus_keep_ghost))]
mod arrow {
    use arrow_schema::{DataType, IntervalUnit as ArrowInterval, TimeUnit as ArrowUnit, UnionMode};

    use super::{ColumnKind, EndWidth, IntervalUnit, KeyWidth, TimeUnit};

    impl TimeUnit {
        fn of(unit: ArrowUnit) -> Self {
            match unit {
                ArrowUnit::Second => Self::Second,
                ArrowUnit::Millisecond => Self::Millisecond,
                ArrowUnit::Microsecond => Self::Microsecond,
                ArrowUnit::Nanosecond => Self::Nanosecond,
            }
        }
    }

    impl ColumnKind {
        /// `None` for a type that no column has.
        pub fn of(data_type: &DataType) -> Option<Self> {
            Some(match data_type {
                DataType::Null => Self::Null,
                DataType::Boolean => Self::Boolean,
                DataType::Int8 => Self::Int8,
                DataType::Int16 => Self::Int16,
                DataType::Int32 => Self::Int32,
                DataType::Int64 => Self::Int64,
                DataType::UInt8 => Self::UInt8,
                DataType::UInt16 => Self::UInt16,
                DataType::UInt32 => Self::UInt32,
                DataType::UInt64 => Self::UInt64,
                DataType::Float16 => Self::Float16,
                DataType::Float32 => Self::Float32,
                DataType::Float64 => Self::Float64,
                DataType::Timestamp(unit, zone) => Self::Timestamp { unit: TimeUnit::of(*unit), zoned: zone.is_some() },
                DataType::Date32 => Self::Date32,
                DataType::Date64 => Self::Date64,
                DataType::Time32(unit) => Self::Time32(TimeUnit::of(*unit)),
                DataType::Time64(unit) => Self::Time64(TimeUnit::of(*unit)),
                DataType::Duration(unit) => Self::Duration(TimeUnit::of(*unit)),
                DataType::Interval(unit) => Self::Interval(match unit {
                    ArrowInterval::YearMonth => IntervalUnit::YearMonth,
                    ArrowInterval::DayTime => IntervalUnit::DayTime,
                    ArrowInterval::MonthDayNano => IntervalUnit::MonthDayNano,
                }),
                DataType::Binary => Self::Binary,
                DataType::FixedSizeBinary(width) => Self::FixedSizeBinary(u32::try_from(*width).ok()?),
                DataType::LargeBinary => Self::LargeBinary,
                DataType::BinaryView => Self::BinaryView,
                DataType::Utf8 => Self::Utf8,
                DataType::LargeUtf8 => Self::LargeUtf8,
                DataType::Utf8View => Self::Utf8View,
                DataType::List(_) => Self::List,
                DataType::ListView(_) => Self::ListView,
                DataType::FixedSizeList(_, width) => Self::FixedSizeList(u32::try_from(*width).ok()?),
                DataType::LargeList(_) => Self::LargeList,
                DataType::LargeListView(_) => Self::LargeListView,
                DataType::Struct(_) => Self::Struct,
                DataType::Union(_, UnionMode::Sparse) => Self::Union { dense: false },
                DataType::Union(_, UnionMode::Dense) => Self::Union { dense: true },
                DataType::Dictionary(key, _) => Self::Dictionary(match Self::of(key)? {
                    Self::Int8 => KeyWidth::Int8,
                    Self::Int16 => KeyWidth::Int16,
                    Self::Int32 => KeyWidth::Int32,
                    Self::Int64 => KeyWidth::Int64,
                    Self::UInt8 => KeyWidth::UInt8,
                    Self::UInt16 => KeyWidth::UInt16,
                    Self::UInt32 => KeyWidth::UInt32,
                    Self::UInt64 => KeyWidth::UInt64,
                    _ => return None,
                }),
                DataType::Decimal32(precision, scale) => Self::Decimal32(*precision, *scale),
                DataType::Decimal64(precision, scale) => Self::Decimal64(*precision, *scale),
                DataType::Decimal128(precision, scale) => Self::Decimal128(*precision, *scale),
                DataType::Decimal256(precision, scale) => Self::Decimal256(*precision, *scale),
                DataType::Map(_, sorted) => Self::Map { sorted: *sorted },
                DataType::RunEndEncoded(ends, _) => Self::RunEnds(match Self::of(ends.data_type())? {
                    Self::Int16 => EndWidth::Int16,
                    Self::Int32 => EndWidth::Int32,
                    Self::Int64 => EndWidth::Int64,
                    _ => return None,
                }),
            })
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field};

    use super::{ColumnKind, EndWidth, KeyWidth};

    #[test]
    fn a_type_that_no_column_has_is_refused() {
        let text = || Box::new(DataType::Utf8);
        let runs = |ends| DataType::RunEndEncoded(Arc::new(Field::new("run_ends", ends, false)), Arc::new(Field::new("values", DataType::Utf8, true)));
        assert_eq!(ColumnKind::of(&DataType::Dictionary(Box::new(DataType::UInt16), text())), Some(ColumnKind::Dictionary(KeyWidth::UInt16)));
        assert_eq!(ColumnKind::of(&DataType::Dictionary(text(), text())), None);
        assert_eq!(ColumnKind::of(&runs(DataType::Int32)), Some(ColumnKind::RunEnds(EndWidth::Int32)));
        assert_eq!(ColumnKind::of(&runs(DataType::UInt32)), None);
        assert_eq!(ColumnKind::of(&DataType::FixedSizeBinary(-1)), None);
    }
}
