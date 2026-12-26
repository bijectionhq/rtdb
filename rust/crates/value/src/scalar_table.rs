//! Which column holds the values of which type.
//!
//! [`denotes`] is the table. A column is what Arrow's type says ([`ColumnKind`]) together with its extension name, and what
//! neither of them can carry stands beside it: the name of a time zone, and the precision and scale of a decimal. Writing a
//! type into a column and reading it back both go by this table, so each reads what the other wrote.
//! `verification/verus/scalar_table` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{
    column_type::{self, ColumnKind},
    decimal_storage::{decimal_storage_precision, decimal_storage_scale},
    extension::ExtensionType,
    logical::{IntervalUnit, ScalarType, TimeUnit},
};
#[cfg(verus_keep_ghost)]
use crate::decimal_storage::carried;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A column of single values.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stored { pub kind: ColumnKind, pub extension: Option<ExtensionType> }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn counted(unit: TimeUnit) -> column_type::TimeUnit {
    match unit {
        TimeUnit::Second => column_type::TimeUnit::Second,
        TimeUnit::Millisecond => column_type::TimeUnit::Millisecond,
        TimeUnit::Microsecond => column_type::TimeUnit::Microsecond,
        TimeUnit::Nanosecond => column_type::TimeUnit::Nanosecond,
    }
}

pub open spec fn spanned(unit: IntervalUnit) -> column_type::IntervalUnit {
    match unit {
        IntervalUnit::YearMonth => column_type::IntervalUnit::YearMonth,
        IntervalUnit::DayTime => column_type::IntervalUnit::DayTime,
        IntervalUnit::MonthDayNano => column_type::IntervalUnit::MonthDayNano,
    }
}

/// `scalar` is a decimal of `bits` whose precision and scale a column carries as `p` and `s`.
pub open spec fn decimal(p: u8, s: i8, bits: int, scalar: ScalarType) -> bool {
    match scalar {
        ScalarType::Decimal { precision, scale, bit_width } =>
            bit_width == bits && p == carried(precision as int, 0, 255) && s == carried(scale as int, -128, 127),
        _ => false,
    }
}

/// `scalar` is a time of `bits` that counts in `unit`.
pub open spec fn time(unit: column_type::TimeUnit, bits: int, scalar: ScalarType) -> bool {
    match scalar {
        ScalarType::Time { unit: own, bit_width } => bit_width == bits && unit == counted(own),
        _ => false,
    }
}

/// The values of a column of `kind` without an extension name have the type `scalar`.
pub open spec fn plain(kind: ColumnKind, scalar: ScalarType) -> bool {
    match kind {
        ColumnKind::Boolean => scalar is Bool,
        ColumnKind::Int8 => scalar is I8,
        ColumnKind::Int16 => scalar is I16,
        ColumnKind::Int32 => scalar is I32,
        ColumnKind::Int64 => scalar is I64,
        ColumnKind::UInt8 => scalar is U8,
        ColumnKind::UInt16 => scalar is U16,
        ColumnKind::UInt32 => scalar is U32,
        ColumnKind::UInt64 => scalar is U64,
        ColumnKind::Float16 => scalar is F16,
        ColumnKind::Float32 => scalar is F32,
        ColumnKind::Float64 => scalar is F64,
        ColumnKind::Utf8 => scalar is Utf8,
        ColumnKind::Binary => scalar is Binary,
        ColumnKind::FixedSizeBinary(size) => match scalar { ScalarType::FixedSizeBinary(own) => own == size, _ => false },
        ColumnKind::Decimal32(p, s) => decimal(p, s, 32, scalar),
        ColumnKind::Decimal64(p, s) => decimal(p, s, 64, scalar),
        ColumnKind::Decimal128(p, s) => decimal(p, s, 128, scalar),
        ColumnKind::Decimal256(p, s) => decimal(p, s, 256, scalar),
        ColumnKind::Date32 => scalar is DateDay,
        ColumnKind::Date64 => scalar is DateMilli,
        ColumnKind::Time32(unit) => time(unit, 32, scalar) && (unit is Second || unit is Millisecond),
        ColumnKind::Time64(unit) => time(unit, 64, scalar) && (unit is Microsecond || unit is Nanosecond),
        ColumnKind::Timestamp { unit, zoned } => match scalar {
            ScalarType::Timestamp { unit: own, timezone } => unit == counted(own) && zoned == (timezone is Some),
            _ => false,
        },
        ColumnKind::Duration(unit) => match scalar { ScalarType::Duration(own) => unit == counted(own), _ => false },
        ColumnKind::Interval(unit) => match scalar { ScalarType::Interval(own) => unit == spanned(own), _ => false },
        _ => false,
    }
}

/// A value of ours can stand in a column of `kind` without an extension name.
pub open spec fn has_type(kind: ColumnKind) -> bool { exists|scalar: ScalarType| #[trigger] plain(kind, scalar) }

/// `kind` without the size of its bytes, which is all that a reader may leave to the cell: the bytes tell it themselves. The
/// digits of a decimal do not tell their scale, and a count of time does not tell whether it is an instant or a local time.
/// A precision or a scale that a column cannot carry stands as 1 in its kind, so two of those are told apart beside it alone.
pub open spec fn bare(kind: ColumnKind) -> ColumnKind {
    match kind {
        ColumnKind::FixedSizeBinary(_) => ColumnKind::FixedSizeBinary(0),
        _ => kind,
    }
}

/// An extension name stands on a column of this kind and on no other.
pub open spec fn carries(kind: ColumnKind, extension: ExtensionType) -> bool {
    match extension {
        ExtensionType::Keyword | ExtensionType::Uri => kind == ColumnKind::Utf8,
        ExtensionType::Uuid => kind == ColumnKind::FixedSizeBinary(16),
        ExtensionType::Oid | ExtensionType::RegClass | ExtensionType::RegProc => kind == ColumnKind::Int32,
        ExtensionType::Interval => kind == ColumnKind::Interval(column_type::IntervalUnit::MonthDayNano),
        ExtensionType::Set => kind == ColumnKind::List,
        ExtensionType::TimestampTzRange => kind == ColumnKind::FixedSizeList(2),
    }
}

/// The values of `column` have the type `scalar`.
pub open spec fn denotes(column: Stored, scalar: ScalarType) -> bool {
    match column.extension {
        None => plain(column.kind, scalar),
        Some(extension) => carries(column.kind, extension) && match extension {
            ExtensionType::Uuid => scalar is Uuid,
            ExtensionType::Keyword => scalar is Keyword,
            ExtensionType::Uri => scalar is Uri,
            ExtensionType::Oid => scalar is Oid,
            ExtensionType::RegClass => scalar is RegClass,
            ExtensionType::RegProc => scalar is RegProc,
            ExtensionType::Interval => scalar is IntervalMonthDayMicro,
            ExtensionType::Set | ExtensionType::TimestampTzRange => false,
        },
    }
}

/// What stands beside the column of `scalar`: the zone of a timestamp, and the precision and scale of a decimal.
pub open spec fn beside(scalar: ScalarType, zone: Option<String>, parameters: Option<(i32, i32)>) -> bool {
    match scalar {
        ScalarType::Timestamp { timezone, .. } => timezone == zone,
        ScalarType::Decimal { precision, scale, .. } => parameters == Some((precision, scale)),
        _ => true,
    }
}

/// `scalar` as far as its column tells it: without the size of its bytes and the name of its zone, and with the precision and
/// the scale that the column carries.
pub open spec fn as_read(scalar: ScalarType) -> ScalarType {
    match scalar {
        ScalarType::FixedSizeBinary(_) => ScalarType::FixedSizeBinary(0),
        ScalarType::Timestamp { unit, timezone: Some(_) } => ScalarType::Timestamp { unit, timezone: Some(arbitrary()) },
        ScalarType::Decimal { precision, scale, bit_width } => ScalarType::Decimal {
            precision: carried(precision as int, 0, 255) as i32, scale: carried(scale as int, -128, 127) as i32, bit_width,
        },
        _ => scalar,
    }
}

/// The type that a reader sees once a vector is opened: an unsigned integer is the signed one of its bits.
pub open spec fn opened(scalar: ScalarType) -> ScalarType {
    match scalar {
        ScalarType::U8 => ScalarType::I8,
        ScalarType::U16 => ScalarType::I16,
        ScalarType::U32 => ScalarType::I32,
        ScalarType::U64 => ScalarType::I64,
        _ => scalar,
    }
}

pub open spec fn number(scalar: ScalarType) -> bool {
    match scalar {
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
        | ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64
        | ScalarType::F16 | ScalarType::F32 | ScalarType::F64 | ScalarType::Decimal { .. } => true,
        _ => false,
    }
}

/// Numbers use the numeric reader. Intervals, URIs and relation names need the value reader.
pub open spec fn list_readable(scalar: ScalarType) -> bool {
    &&& !number(scalar)
    &&& !(scalar is Interval)
    &&& !(scalar is IntervalMonthDayMicro)
    &&& !(scalar is Uri)
    &&& !(scalar is RegClass)
}

/// A column of `kind` holds other columns.
pub open spec fn holds_columns(kind: ColumnKind) -> bool {
    match kind {
        ColumnKind::List | ColumnKind::ListView | ColumnKind::FixedSizeList(_) | ColumnKind::LargeList
        | ColumnKind::LargeListView | ColumnKind::Struct | ColumnKind::Union { .. } | ColumnKind::Dictionary(_)
        | ColumnKind::Map { .. } | ColumnKind::RunEnds(_) => true,
        _ => false,
    }
}

/// A layout that Arrow knows and that no page of ours has.
pub open spec fn foreign(kind: ColumnKind) -> bool {
    kind is ListView || kind is LargeList || kind is LargeListView || kind is Dictionary
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(unit)))]
pub fn column_unit(unit: TimeUnit) -> column_type::TimeUnit {
    match unit {
        TimeUnit::Second => column_type::TimeUnit::Second,
        TimeUnit::Millisecond => column_type::TimeUnit::Millisecond,
        TimeUnit::Microsecond => column_type::TimeUnit::Microsecond,
        TimeUnit::Nanosecond => column_type::TimeUnit::Nanosecond,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures unit == counted(out)))]
pub fn scalar_unit(unit: column_type::TimeUnit) -> TimeUnit {
    match unit {
        column_type::TimeUnit::Second => TimeUnit::Second,
        column_type::TimeUnit::Millisecond => TimeUnit::Millisecond,
        column_type::TimeUnit::Microsecond => TimeUnit::Microsecond,
        column_type::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
    }
}

/// The only kind of column on which an extension name stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures carries(out, extension), forall|kind: ColumnKind| #[trigger] carries(kind, extension) ==> kind == out,
))]
pub fn carrier(extension: ExtensionType) -> ColumnKind {
    match extension {
        ExtensionType::Keyword | ExtensionType::Uri => ColumnKind::Utf8,
        ExtensionType::Uuid => ColumnKind::FixedSizeBinary(16),
        ExtensionType::Oid | ExtensionType::RegClass | ExtensionType::RegProc => ColumnKind::Int32,
        ExtensionType::Interval => ColumnKind::Interval(column_type::IntervalUnit::MonthDayNano),
        ExtensionType::Set => ColumnKind::List,
        ExtensionType::TimestampTzRange => ColumnKind::FixedSizeList(2),
    }
}

/// The column that holds values of the type `scalar`. `None` for a type that no value has: a negative size, a decimal or a
/// time of another width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(column) => denotes(column, *scalar),
    None => forall|column: Stored| !#[trigger] denotes(column, *scalar),
}))]
pub fn stored(scalar: &ScalarType) -> Option<Stored> {
    let extension = match scalar {
        ScalarType::Keyword => Some(ExtensionType::Keyword),
        ScalarType::Uuid => Some(ExtensionType::Uuid),
        ScalarType::Uri => Some(ExtensionType::Uri),
        ScalarType::Oid => Some(ExtensionType::Oid),
        ScalarType::RegClass => Some(ExtensionType::RegClass),
        ScalarType::RegProc => Some(ExtensionType::RegProc),
        ScalarType::IntervalMonthDayMicro => Some(ExtensionType::Interval),
        _ => None,
    };
    let kind = match scalar {
        ScalarType::Bool => ColumnKind::Boolean,
        ScalarType::I8 => ColumnKind::Int8,
        ScalarType::I16 => ColumnKind::Int16,
        ScalarType::I32 => ColumnKind::Int32,
        ScalarType::I64 => ColumnKind::Int64,
        ScalarType::U8 => ColumnKind::UInt8,
        ScalarType::U16 => ColumnKind::UInt16,
        ScalarType::U32 => ColumnKind::UInt32,
        ScalarType::U64 => ColumnKind::UInt64,
        ScalarType::F16 => ColumnKind::Float16,
        ScalarType::F32 => ColumnKind::Float32,
        ScalarType::F64 => ColumnKind::Float64,
        ScalarType::Utf8 => ColumnKind::Utf8,
        ScalarType::Binary => ColumnKind::Binary,
        ScalarType::FixedSizeBinary(size) => {
            if *size < 0 { return None; }
            ColumnKind::FixedSizeBinary(*size as u32)
        }
        ScalarType::Decimal { precision, scale, bit_width } => {
            let p = decimal_storage_precision(*precision);
            let s = decimal_storage_scale(*scale);
            match *bit_width {
                32 => ColumnKind::Decimal32(p, s),
                64 => ColumnKind::Decimal64(p, s),
                128 => ColumnKind::Decimal128(p, s),
                256 => ColumnKind::Decimal256(p, s),
                _ => return None,
            }
        }
        ScalarType::DateDay => ColumnKind::Date32,
        ScalarType::DateMilli => ColumnKind::Date64,
        ScalarType::Time { unit, bit_width } => match (*unit, *bit_width) {
            (TimeUnit::Second | TimeUnit::Millisecond, 32) => ColumnKind::Time32(column_unit(*unit)),
            (TimeUnit::Microsecond | TimeUnit::Nanosecond, 64) => ColumnKind::Time64(column_unit(*unit)),
            _ => return None,
        },
        ScalarType::Timestamp { unit, timezone } => ColumnKind::Timestamp { unit: column_unit(*unit), zoned: timezone.is_some() },
        ScalarType::Duration(unit) => ColumnKind::Duration(column_unit(*unit)),
        ScalarType::Interval(IntervalUnit::YearMonth) => ColumnKind::Interval(column_type::IntervalUnit::YearMonth),
        ScalarType::Interval(IntervalUnit::DayTime) => ColumnKind::Interval(column_type::IntervalUnit::DayTime),
        ScalarType::Interval(IntervalUnit::MonthDayNano) => ColumnKind::Interval(column_type::IntervalUnit::MonthDayNano),
        ScalarType::IntervalMonthDayMicro => carrier(ExtensionType::Interval),
        ScalarType::Keyword => carrier(ExtensionType::Keyword),
        ScalarType::Uuid => carrier(ExtensionType::Uuid),
        ScalarType::Uri => carrier(ExtensionType::Uri),
        ScalarType::Oid => carrier(ExtensionType::Oid),
        ScalarType::RegClass => carrier(ExtensionType::RegClass),
        ScalarType::RegProc => carrier(ExtensionType::RegProc),
    };
    Some(Stored { kind, extension })
}

/// The type of the values of `column`, with the zone and the precision and scale that stand beside it. `None` where the
/// column holds no single values, or what stands beside it doesn't fit it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(scalar) => denotes(column, scalar) && beside(scalar, zone, parameters),
    None => forall|scalar: ScalarType| #[trigger] denotes(column, scalar) ==> !beside(scalar, zone, parameters),
}))]
pub fn scalar_of(column: Stored, zone: Option<String>, parameters: Option<(i32, i32)>) -> Option<ScalarType> {
    if let Some(extension) = column.extension {
        if column.kind != carrier(extension) { return None; }
        return match extension {
            ExtensionType::Uuid => Some(ScalarType::Uuid),
            ExtensionType::Keyword => Some(ScalarType::Keyword),
            ExtensionType::Uri => Some(ScalarType::Uri),
            ExtensionType::Oid => Some(ScalarType::Oid),
            ExtensionType::RegClass => Some(ScalarType::RegClass),
            ExtensionType::RegProc => Some(ScalarType::RegProc),
            ExtensionType::Interval => Some(ScalarType::IntervalMonthDayMicro),
            ExtensionType::Set | ExtensionType::TimestampTzRange => None,
        };
    }
    Some(match column.kind {
        ColumnKind::Boolean => ScalarType::Bool,
        ColumnKind::Int8 => ScalarType::I8,
        ColumnKind::Int16 => ScalarType::I16,
        ColumnKind::Int32 => ScalarType::I32,
        ColumnKind::Int64 => ScalarType::I64,
        ColumnKind::UInt8 => ScalarType::U8,
        ColumnKind::UInt16 => ScalarType::U16,
        ColumnKind::UInt32 => ScalarType::U32,
        ColumnKind::UInt64 => ScalarType::U64,
        ColumnKind::Float16 => ScalarType::F16,
        ColumnKind::Float32 => ScalarType::F32,
        ColumnKind::Float64 => ScalarType::F64,
        ColumnKind::Utf8 => ScalarType::Utf8,
        ColumnKind::Binary => ScalarType::Binary,
        ColumnKind::FixedSizeBinary(size) => {
            if size > i32::MAX as u32 { return None; }
            ScalarType::FixedSizeBinary(size as i32)
        }
        ColumnKind::Decimal32(p, s) => return decimal_of(p, s, 32, parameters),
        ColumnKind::Decimal64(p, s) => return decimal_of(p, s, 64, parameters),
        ColumnKind::Decimal128(p, s) => return decimal_of(p, s, 128, parameters),
        ColumnKind::Decimal256(p, s) => return decimal_of(p, s, 256, parameters),
        ColumnKind::Date32 => ScalarType::DateDay,
        ColumnKind::Date64 => ScalarType::DateMilli,
        ColumnKind::Time32(column_type::TimeUnit::Second) => ScalarType::Time { unit: TimeUnit::Second, bit_width: 32 },
        ColumnKind::Time32(column_type::TimeUnit::Millisecond) => ScalarType::Time { unit: TimeUnit::Millisecond, bit_width: 32 },
        ColumnKind::Time64(column_type::TimeUnit::Microsecond) => ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 },
        ColumnKind::Time64(column_type::TimeUnit::Nanosecond) => ScalarType::Time { unit: TimeUnit::Nanosecond, bit_width: 64 },
        ColumnKind::Timestamp { unit, zoned } => {
            if zoned != zone.is_some() { return None; }
            ScalarType::Timestamp { unit: scalar_unit(unit), timezone: zone }
        }
        ColumnKind::Duration(unit) => ScalarType::Duration(scalar_unit(unit)),
        ColumnKind::Interval(column_type::IntervalUnit::YearMonth) => ScalarType::Interval(IntervalUnit::YearMonth),
        ColumnKind::Interval(column_type::IntervalUnit::DayTime) => ScalarType::Interval(IntervalUnit::DayTime),
        ColumnKind::Interval(column_type::IntervalUnit::MonthDayNano) => ScalarType::Interval(IntervalUnit::MonthDayNano),
        _ => return None,
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(scalar) => decimal(p, s, bits as int, scalar) && beside(scalar, None, parameters),
    None => forall|scalar: ScalarType| #[trigger] decimal(p, s, bits as int, scalar) ==> !beside(scalar, None, parameters),
}))]
fn decimal_of(p: u8, s: i8, bits: u16, parameters: Option<(i32, i32)>) -> Option<ScalarType> {
    match parameters {
        Some((precision, scale)) => {
            if p != decimal_storage_precision(precision) || s != decimal_storage_scale(scale) { return None; }
            Some(ScalarType::Decimal { precision, scale, bit_width: bits })
        }
        None => None,
    }
}

/// Whether a cell of a column of the one kind may be read as one of the other. Only a size of bytes may differ. The name of a
/// zone is no part of a kind, and it changes no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bare(a) == bare(b)),
    forall|x: ScalarType, y: ScalarType| #[trigger] plain(a, x) && #[trigger] plain(b, y) ==> out == (as_read(x) == as_read(y)),
))]
pub fn read_alike(a: ColumnKind, b: ColumnKind) -> bool {
    match (a, b) {
        (ColumnKind::FixedSizeBinary(_), ColumnKind::FixedSizeBinary(_)) => true,
        _ => a == b,
    }
}

/// The type of an unsigned integer once its vector is opened. `None` for a type that stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(own) => own == opened(*scalar) && own != *scalar,
    None => opened(*scalar) == *scalar,
}))]
pub fn signed_type(scalar: &ScalarType) -> Option<ScalarType> {
    match scalar {
        ScalarType::U8 => Some(ScalarType::I8),
        ScalarType::U16 => Some(ScalarType::I16),
        ScalarType::U32 => Some(ScalarType::I32),
        ScalarType::U64 => Some(ScalarType::I64),
        _ => None,
    }
}

/// Whether the scalar list has a reader for this logical type, including its extension.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == list_readable(*scalar)))]
pub(crate) fn list_reader(scalar: &ScalarType) -> bool {
    match scalar {
        ScalarType::Bool | ScalarType::Utf8 | ScalarType::Keyword | ScalarType::Binary | ScalarType::FixedSizeBinary(_)
        | ScalarType::Uuid | ScalarType::Oid | ScalarType::RegProc | ScalarType::DateDay | ScalarType::DateMilli
        | ScalarType::Time { .. } | ScalarType::Timestamp { .. } | ScalarType::Duration(_) => true,
        ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 | ScalarType::U8 | ScalarType::U16
        | ScalarType::U32 | ScalarType::U64 | ScalarType::F16 | ScalarType::F32 | ScalarType::F64
        | ScalarType::Decimal { .. } | ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro | ScalarType::Uri
        | ScalarType::RegClass => false,
    }
}

/// The kind of column that holds the bits of an unsigned one as signed integers. `None` for a column that stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(own) => has_type(kind)
        && forall|scalar: ScalarType| #[trigger] plain(kind, scalar) ==> plain(own, opened(scalar)) && opened(scalar) != scalar,
    None => forall|scalar: ScalarType| #[trigger] plain(kind, scalar) ==> opened(scalar) == scalar,
}))]
pub fn signed_kind(kind: ColumnKind) -> Option<ColumnKind> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(kind is UInt8 ==> plain(kind, ScalarType::U8));
        assert(kind is UInt16 ==> plain(kind, ScalarType::U16));
        assert(kind is UInt32 ==> plain(kind, ScalarType::U32));
        assert(kind is UInt64 ==> plain(kind, ScalarType::U64));
    }
    match kind {
        ColumnKind::UInt8 => Some(ColumnKind::Int8),
        ColumnKind::UInt16 => Some(ColumnKind::Int16),
        ColumnKind::UInt32 => Some(ColumnKind::Int32),
        ColumnKind::UInt64 => Some(ColumnKind::Int64),
        _ => None,
    }
}

/// Whether a value of a client's column can be one that SQL has no place for: an unsigned integer above the signed ones of its
/// width, or a local time outside the calendar, which only a count of seconds can reach.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kind is Timestamp ==> out == (kind == (ColumnKind::Timestamp { unit: column_type::TimeUnit::Second, zoned: false })),
    forall|scalar: ScalarType| #[trigger] plain(kind, scalar) ==>
        out == (opened(scalar) != scalar || scalar == (ScalarType::Timestamp { unit: TimeUnit::Second, timezone: None })),
    out ==> has_type(kind),
))]
pub fn is_judged(kind: ColumnKind) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        let local = ColumnKind::Timestamp { unit: column_type::TimeUnit::Second, zoned: false };
        assert(kind == local ==> plain(kind, ScalarType::Timestamp { unit: TimeUnit::Second, timezone: None }));
    }
    match kind {
        ColumnKind::Timestamp { unit: column_type::TimeUnit::Second, zoned } => !zoned,
        _ => signed_kind(kind).is_some(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|scalar: ScalarType| #[trigger] plain(kind, scalar) ==> out == number(scalar),
    out ==> has_type(kind),
))]
pub fn is_number(kind: ColumnKind) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        match kind {
            ColumnKind::Int8 => { assert(plain(kind, ScalarType::I8)); }
            ColumnKind::Int16 => { assert(plain(kind, ScalarType::I16)); }
            ColumnKind::Int32 => { assert(plain(kind, ScalarType::I32)); }
            ColumnKind::Int64 => { assert(plain(kind, ScalarType::I64)); }
            ColumnKind::UInt8 => { assert(plain(kind, ScalarType::U8)); }
            ColumnKind::UInt16 => { assert(plain(kind, ScalarType::U16)); }
            ColumnKind::UInt32 => { assert(plain(kind, ScalarType::U32)); }
            ColumnKind::UInt64 => { assert(plain(kind, ScalarType::U64)); }
            ColumnKind::Float16 => { assert(plain(kind, ScalarType::F16)); }
            ColumnKind::Float32 => { assert(plain(kind, ScalarType::F32)); }
            ColumnKind::Float64 => { assert(plain(kind, ScalarType::F64)); }
            ColumnKind::Decimal32(p, s) => {
                assert(plain(kind, ScalarType::Decimal { precision: p as i32, scale: s as i32, bit_width: 32 }));
            }
            ColumnKind::Decimal64(p, s) => {
                assert(plain(kind, ScalarType::Decimal { precision: p as i32, scale: s as i32, bit_width: 64 }));
            }
            ColumnKind::Decimal128(p, s) => {
                assert(plain(kind, ScalarType::Decimal { precision: p as i32, scale: s as i32, bit_width: 128 }));
            }
            ColumnKind::Decimal256(p, s) => {
                assert(plain(kind, ScalarType::Decimal { precision: p as i32, scale: s as i32, bit_width: 256 }));
            }
            _ => {}
        }
    }
    match kind {
        ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32 | ColumnKind::Int64
        | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32 | ColumnKind::UInt64
        | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64
        | ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..) | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..) => true,
        _ => false,
    }
}

/// Whether the values of a column of `kind` have a type of ours.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|scalar: ScalarType| #[trigger] plain(kind, scalar) ==> out,
    out ==> !holds_columns(kind) && !(kind is Null || kind is LargeUtf8 || kind is LargeBinary || kind is Utf8View || kind is BinaryView),
))]
pub fn has_scalar(kind: ColumnKind) -> bool {
    match kind {
        ColumnKind::Boolean | ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32 | ColumnKind::Int64
        | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32 | ColumnKind::UInt64
        | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64
        | ColumnKind::Timestamp { .. } | ColumnKind::Date32 | ColumnKind::Date64 | ColumnKind::Time32(_) | ColumnKind::Time64(_)
        | ColumnKind::Duration(_) | ColumnKind::Interval(_)
        | ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..) | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..)
        | ColumnKind::Utf8 | ColumnKind::Binary | ColumnKind::FixedSizeBinary(_) => true,
        _ => false,
    }
}

/// Whether the cells of a column of `kind` can be copied without a look at another column or at their bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> !holds_columns(kind),
    forall|scalar: ScalarType| #[trigger] plain(kind, scalar) ==> out,
    kind is Null ==> out,
))]
pub fn is_flat(kind: ColumnKind) -> bool {
    match kind {
        ColumnKind::Null | ColumnKind::LargeUtf8 | ColumnKind::LargeBinary => true,
        _ => has_scalar(kind),
    }
}

/// Whether a column of `kind` holds columns that this crate copies cell by cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (holds_columns(kind) && !foreign(kind)),
))]
pub fn is_nested(kind: ColumnKind) -> bool {
    match kind {
        ColumnKind::Struct | ColumnKind::List | ColumnKind::FixedSizeList(_) | ColumnKind::Map { .. }
        | ColumnKind::Union { .. } | ColumnKind::RunEnds(_) => true,
        _ => false,
    }
}
