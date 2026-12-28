//! The type of a column, as every rule about columns sees it.
//!
//! [`ColumnKind::of`] translates Arrow's `DataType` once, with an arm for each type. A type that no column has is refused: a
//! dictionary whose keys are no integers, run ends of another width, a negative size. The rules then decide over the types
//! here, which a contract can name. [`ColumnTree`] is a column with all that lies below it. The Verus areas `column_shape`,
//! `event_page_rules`, `event_columns`, `schema_text`, `run_limit`, `projection_step` and `cell_rules` mount this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum TimeUnit { Second, Millisecond, Microsecond, Nanosecond }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum IntervalUnit { YearMonth, DayTime, MonthDayNano }

/// The keys of a dictionary.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum KeyWidth { Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64 }

/// The numbers that say where a run ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum EndWidth { Int16, Int32, Int64 }

/// A type without its children and without the name of a time zone.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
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

#[cfg(verus_keep_ghost)]
verus! {
impl vstd::std_specs::cmp::PartialEqSpecImpl for TimeUnit {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}
impl vstd::std_specs::cmp::PartialEqSpecImpl for IntervalUnit {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}
impl vstd::std_specs::cmp::PartialEqSpecImpl for KeyWidth {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}
impl vstd::std_specs::cmp::PartialEqSpecImpl for EndWidth {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}
impl vstd::std_specs::cmp::PartialEqSpecImpl for ColumnKind {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for TimeUnit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Second, Self::Second) | (Self::Millisecond, Self::Millisecond)
            | (Self::Microsecond, Self::Microsecond) | (Self::Nanosecond, Self::Nanosecond) => true,
            _ => false,
        }
    }
}
impl Eq for TimeUnit {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for IntervalUnit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::YearMonth, Self::YearMonth) | (Self::DayTime, Self::DayTime)
            | (Self::MonthDayNano, Self::MonthDayNano) => true,
            _ => false,
        }
    }
}
impl Eq for IntervalUnit {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for KeyWidth {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Int8, Self::Int8) | (Self::Int16, Self::Int16) | (Self::Int32, Self::Int32) | (Self::Int64, Self::Int64)
            | (Self::UInt8, Self::UInt8) | (Self::UInt16, Self::UInt16) | (Self::UInt32, Self::UInt32) | (Self::UInt64, Self::UInt64) => true,
            _ => false,
        }
    }
}
impl Eq for KeyWidth {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for EndWidth {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Int16, Self::Int16) | (Self::Int32, Self::Int32) | (Self::Int64, Self::Int64) => true,
            _ => false,
        }
    }
}
impl Eq for EndWidth {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for ColumnKind {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) | (Self::Boolean, Self::Boolean)
            | (Self::Int8, Self::Int8) | (Self::Int16, Self::Int16) | (Self::Int32, Self::Int32) | (Self::Int64, Self::Int64)
            | (Self::UInt8, Self::UInt8) | (Self::UInt16, Self::UInt16) | (Self::UInt32, Self::UInt32) | (Self::UInt64, Self::UInt64)
            | (Self::Float16, Self::Float16) | (Self::Float32, Self::Float32) | (Self::Float64, Self::Float64)
            | (Self::Date32, Self::Date32) | (Self::Date64, Self::Date64)
            | (Self::Binary, Self::Binary) | (Self::LargeBinary, Self::LargeBinary) | (Self::BinaryView, Self::BinaryView)
            | (Self::Utf8, Self::Utf8) | (Self::LargeUtf8, Self::LargeUtf8) | (Self::Utf8View, Self::Utf8View)
            | (Self::List, Self::List) | (Self::ListView, Self::ListView)
            | (Self::LargeList, Self::LargeList) | (Self::LargeListView, Self::LargeListView)
            | (Self::Struct, Self::Struct) => true,
            (Self::Timestamp { unit: a, zoned: za }, Self::Timestamp { unit: b, zoned: zb }) => *a == *b && *za == *zb,
            (Self::Time32(a), Self::Time32(b)) | (Self::Time64(a), Self::Time64(b)) | (Self::Duration(a), Self::Duration(b)) => *a == *b,
            (Self::Interval(a), Self::Interval(b)) => *a == *b,
            (Self::FixedSizeBinary(a), Self::FixedSizeBinary(b)) | (Self::FixedSizeList(a), Self::FixedSizeList(b)) => *a == *b,
            (Self::Union { dense: a }, Self::Union { dense: b }) => *a == *b,
            (Self::Dictionary(a), Self::Dictionary(b)) => *a == *b,
            (Self::Decimal32(pa, sa), Self::Decimal32(pb, sb))
            | (Self::Decimal64(pa, sa), Self::Decimal64(pb, sb))
            | (Self::Decimal128(pa, sa), Self::Decimal128(pb, sb))
            | (Self::Decimal256(pa, sa), Self::Decimal256(pb, sb)) => *pa == *pb && *sa == *sb,
            (Self::Map { sorted: a }, Self::Map { sorted: b }) => *a == *b,
            (Self::RunEnds(a), Self::RunEnds(b)) => *a == *b,
            _ => false,
        }
    }
}
impl Eq for ColumnKind {}

/// A column with its name and everything below it, lent from Arrow's field.
pub struct ColumnTree<'a> {
    /// Empty for the values of a dictionary, which are a type and no field.
    pub name: &'a [u8],
    pub nullable: bool,
    /// The tag of a leg in its union, and 0 for a column that is no leg.
    pub tag: i8,
    pub kind: ColumnKind,
    /// The time zone of a timestamp that has one.
    pub zone: &'a [u8],
    /// The metadata in the order of its keys.
    pub pairs: Vec<(&'a [u8], &'a [u8])>,
    /// The item of a list, the fields of a struct, the legs of a union, the values of a dictionary, or the ends and the values
    /// of runs.
    pub children: Vec<ColumnTree<'a>>,
}

// The areas that mount this file do not see the translation from Arrow. `w20_c01_steps` mounts its decisions by themselves.
#[cfg(all(feature = "arrow", any(not(verus_keep_ghost), feature = "verus")))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_type_step;
#[cfg(all(feature = "arrow", any(not(verus_keep_ghost), feature = "verus")))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_type_w41_step;
#[cfg(all(feature = "arrow", any(not(verus_keep_ghost), feature = "verus")))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_type_w43_step;

#[cfg(all(feature = "arrow", any(not(verus_keep_ghost), feature = "verus")))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
mod arrow {
    use arrow_schema::{DataType, Field, IntervalUnit as ArrowInterval, Schema, TimeUnit as ArrowUnit, UnionMode};

    use super::{ColumnKind, ColumnTree, IntervalUnit, TimeUnit, column_type_step, column_type_w41_step, column_type_w43_step};

    fn sorted<'a>(metadata: impl IntoIterator<Item = (&'a String, &'a String)>) -> Vec<(&'a [u8], &'a [u8])> {
        let mut pairs: Vec<_> = metadata.into_iter().map(|(key, value)| (key.as_bytes(), value.as_bytes())).collect();
        pairs.sort_unstable();
        pairs
    }

    impl<'a> ColumnTree<'a> {
        /// `None` where the column, or one below it, has a type that no column has.
        pub fn of(field: &'a Field) -> Option<Self> {
            Some(Self {
                name: field.name().as_bytes(), nullable: field.is_nullable(), pairs: sorted(field.metadata()),
                ..Self::of_type(field.data_type())?
            })
        }

        /// The columns of a schema as the fields of a struct without a name, with the schema's own metadata.
        pub fn of_schema(schema: &'a Schema) -> Option<Self> {
            Some(Self {
                name: &[], nullable: false, tag: 0, kind: ColumnKind::Struct, zone: &[], pairs: sorted(schema.metadata()),
                children: schema.fields().iter().map(|field| Self::of(field)).collect::<Option<_>>()?,
            })
        }

        fn of_type(data_type: &'a DataType) -> Option<Self> {
            let children = match data_type {
                DataType::List(item) | DataType::ListView(item) | DataType::FixedSizeList(item, _) | DataType::LargeList(item)
                    | DataType::LargeListView(item) | DataType::Map(item, _) => vec![Self::of(item)?],
                DataType::Struct(fields) => fields.iter().map(|field| Self::of(field)).collect::<Option<_>>()?,
                DataType::Union(legs, _) =>
                    legs.iter().map(|(tag, field)| Some(Self { tag, ..Self::of(field)? })).collect::<Option<_>>()?,
                DataType::Dictionary(_, values) => vec![Self::of_type(values)?],
                DataType::RunEndEncoded(ends, values) => vec![Self::of(ends)?, Self::of(values)?],
                DataType::Null | DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                    | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 | DataType::Float16
                    | DataType::Float32 | DataType::Float64 | DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
                    | DataType::Time32(_) | DataType::Time64(_) | DataType::Duration(_) | DataType::Interval(_)
                    | DataType::Binary | DataType::FixedSizeBinary(_) | DataType::LargeBinary | DataType::BinaryView
                    | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Decimal32(..)
                    | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..) => Vec::new(),
            };
            let named = match data_type { DataType::Timestamp(_, Some(zone)) => Some(zone.as_bytes()), _ => None };
            let zone = column_type_w41_step::zone_or(named, &[]);
            Some(Self { name: &[], nullable: false, tag: 0, kind: ColumnKind::of(data_type)?, zone, pairs: Vec::new(), children })
        }
    }

    fn time_unit(unit: ArrowUnit) -> TimeUnit {
        match unit {
            ArrowUnit::Second => TimeUnit::Second,
            ArrowUnit::Millisecond => TimeUnit::Millisecond,
            ArrowUnit::Microsecond => TimeUnit::Microsecond,
            ArrowUnit::Nanosecond => TimeUnit::Nanosecond,
        }
    }

    fn interval_unit(unit: ArrowInterval) -> IntervalUnit {
        match unit {
            ArrowInterval::YearMonth => IntervalUnit::YearMonth,
            ArrowInterval::DayTime => IntervalUnit::DayTime,
            ArrowInterval::MonthDayNano => IntervalUnit::MonthDayNano,
        }
    }

    impl ColumnKind {
        /// `None` for a type that no column has.
        pub fn of(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::FixedSizeBinary(width) => Some(Self::FixedSizeBinary(column_type_step::size(*width)?)),
                DataType::FixedSizeList(_, width) => Some(Self::FixedSizeList(column_type_step::size(*width)?)),
                DataType::Dictionary(key, _) => column_type_w43_step::dictionary(Self::of(key)?),
                DataType::RunEndEncoded(ends, _) => column_type_w43_step::runs(Self::of(ends.data_type())?),
                DataType::List(_) | DataType::ListView(_) | DataType::LargeList(_) | DataType::LargeListView(_)
                | DataType::Struct(_) | DataType::Union(..) | DataType::Map(..) => Self::nested(data_type),
                DataType::Null | DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                | DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Timestamp(..)
                | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)
                | DataType::Duration(_) | DataType::Interval(_) | DataType::Binary | DataType::LargeBinary
                | DataType::BinaryView | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                | DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..)
                | DataType::Decimal256(..) => Self::scalar(data_type),
            }
        }

        fn scalar(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::Null => Some(Self::Null),
                DataType::Boolean => Some(Self::Boolean),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Self::signed_integer(data_type),
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => Self::unsigned_integer(data_type),
                DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Decimal32(..)
                | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..) => Self::real_number(data_type),
                DataType::Timestamp(..) | DataType::Date32 | DataType::Date64 | DataType::Time32(_)
                | DataType::Time64(_) | DataType::Duration(_) | DataType::Interval(_) => Self::temporal(data_type),
                _ => Self::bytes(data_type),
            }
        }

        fn signed_integer(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::Int8 => Some(Self::Int8),
                DataType::Int16 => Some(Self::Int16),
                DataType::Int32 => Some(Self::Int32),
                DataType::Int64 => Some(Self::Int64),
                _ => None,
            }
        }

        fn unsigned_integer(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::UInt8 => Some(Self::UInt8),
                DataType::UInt16 => Some(Self::UInt16),
                DataType::UInt32 => Some(Self::UInt32),
                DataType::UInt64 => Some(Self::UInt64),
                _ => None,
            }
        }

        fn real_number(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::Float16 => Some(Self::Float16),
                DataType::Float32 => Some(Self::Float32),
                DataType::Float64 => Some(Self::Float64),
                DataType::Decimal32(precision, scale) => Some(Self::Decimal32(*precision, *scale)),
                DataType::Decimal64(precision, scale) => Some(Self::Decimal64(*precision, *scale)),
                DataType::Decimal128(precision, scale) => Some(Self::Decimal128(*precision, *scale)),
                DataType::Decimal256(precision, scale) => Some(Self::Decimal256(*precision, *scale)),
                _ => None,
            }
        }

        fn temporal(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::Timestamp(unit, zone) => Some(Self::Timestamp { unit: time_unit(*unit), zoned: zone.is_some() }),
                DataType::Date32 => Some(Self::Date32),
                DataType::Date64 => Some(Self::Date64),
                DataType::Time32(unit) => Some(Self::Time32(time_unit(*unit))),
                DataType::Time64(unit) => Some(Self::Time64(time_unit(*unit))),
                DataType::Duration(unit) => Some(Self::Duration(time_unit(*unit))),
                DataType::Interval(unit) => Some(Self::Interval(interval_unit(*unit))),
                _ => None,
            }
        }

        fn bytes(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::Binary => Some(Self::Binary),
                DataType::LargeBinary => Some(Self::LargeBinary),
                DataType::BinaryView => Some(Self::BinaryView),
                DataType::Utf8 => Some(Self::Utf8),
                DataType::LargeUtf8 => Some(Self::LargeUtf8),
                DataType::Utf8View => Some(Self::Utf8View),
                _ => None,
            }
        }

        fn nested(data_type: &DataType) -> Option<Self> {
            match data_type {
                DataType::List(_) => Some(Self::List),
                DataType::ListView(_) => Some(Self::ListView),
                DataType::LargeList(_) => Some(Self::LargeList),
                DataType::LargeListView(_) => Some(Self::LargeListView),
                DataType::Struct(_) => Some(Self::Struct),
                DataType::Union(_, mode) => Some(Self::Union { dense: *mode == UnionMode::Dense }),
                DataType::Map(_, sorted) => Some(Self::Map { sorted: *sorted }),
                _ => None,
            }
        }
    }
}

#[cfg(all(test, feature = "arrow", not(verus_keep_ghost)))]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field};

    use super::{ColumnKind, EndWidth, KeyWidth};

    #[test]
    fn scalar_widths_and_scales_survive_translation() {
        for (data_type, kind) in [
            (DataType::Null, ColumnKind::Null),
            (DataType::Boolean, ColumnKind::Boolean),
            (DataType::Int64, ColumnKind::Int64),
            (DataType::UInt8, ColumnKind::UInt8),
            (DataType::Float16, ColumnKind::Float16),
            (DataType::Decimal128(18, -2), ColumnKind::Decimal128(18, -2)),
            (DataType::Date64, ColumnKind::Date64),
            (DataType::LargeUtf8, ColumnKind::LargeUtf8),
            (DataType::FixedSizeBinary(0), ColumnKind::FixedSizeBinary(0)),
        ] {
            assert_eq!(ColumnKind::of(&data_type), Some(kind));
        }
    }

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
