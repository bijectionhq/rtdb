//! The key cells of a flat Arrow column, read without a `Value`.
//!
//! A grouping and an equi-join bind their key columns here, so both read one cell for a row and give it one hash. Two
//! columns of one [`KeyKind`] hold equal keys exactly where their cells are equal. A column of any other layout does not
//! bind, and its reader takes the general path.

use std::num::NonZeroU32;

use arrow_array::types::{
    ArrowPrimitiveType, Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::{Array, BinaryArray, BooleanArray, PrimitiveArray, StringArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use rtdb_columnar::Column;
use rtdb_value::logical::{LogicalType, ScalarType, TimeUnit};

use crate::reduction::without_nullability;
use crate::slot_table::{bytes_hash, word_hash};

/// What the cells of a key column stand for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyKind {
    I64,
    /// A timestamp with a time zone.
    Instant(TimeUnit),
    Bool,
    Utf8,
    Binary,
}

impl KeyKind {
    pub(crate) fn of(logical: &LogicalType) -> Option<Self> {
        match without_nullability(logical) {
            LogicalType::Scalar(ScalarType::I64) => Some(Self::I64),
            LogicalType::Scalar(ScalarType::Bool) => Some(Self::Bool),
            LogicalType::Scalar(ScalarType::Utf8) => Some(Self::Utf8),
            LogicalType::Scalar(ScalarType::Binary) => Some(Self::Binary),
            LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: Some(_) }) => Some(Self::Instant(*unit)),
            _ => None,
        }
    }
}

/// One key cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyCell<'a> {
    Null,
    I64(i64),
    Bool(bool),
    Bytes(&'a [u8]),
}

impl KeyCell<'_> {
    #[inline]
    pub(crate) fn hash(self) -> u64 {
        match self {
            Self::Null => 0x9e37_79b9_7f4a_7c15,
            Self::I64(value) => word_hash(value as u64),
            Self::Bool(false) => 0x1319_8a2e_0370_7344,
            Self::Bool(true) => 0x243f_6a88_85a3_08d3,
            Self::Bytes(bytes) => bytes_hash(bytes),
        }
    }
}

/// The number of a group or of a build row, in four bytes with room for "none".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Place(NonZeroU32);

impl Place {
    /// `None` for a number that does not fit.
    #[inline]
    pub(crate) fn new(number: usize) -> Option<Self> {
        u32::try_from(number).ok()?.checked_add(1).and_then(NonZeroU32::new).map(Self)
    }

    #[inline]
    pub(crate) fn number(self) -> usize { (self.0.get() - 1) as usize }
}

/// A place with the hash of its key, for a key that is long to compare or to hash again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HashedPlace {
    pub(crate) hash: u32,
    pub(crate) place: Place,
}

// A free slot of a table takes no more room than a taken one.
const _: () = assert!(size_of::<Option<Place>>() == 4 && size_of::<Option<HashedPlace>>() == 8);

/// The key cells of one column.
#[derive(Clone, Copy)]
pub(crate) enum KeyColumn<'a> {
    Nulls,
    I64(&'a [i64], Option<&'a NullBuffer>),
    Bool(&'a BooleanArray),
    Utf8(&'a StringArray),
    Binary(&'a BinaryArray),
}

impl<'a> KeyColumn<'a> {
    /// The cells of a flat column of `len` rows and their kind. A column of the null type has no kind and fits any.
    pub(crate) fn bind(column: &'a Column, len: usize) -> Option<(Option<KeyKind>, Self)> {
        let (array, logical) = flat(column, len)?;
        let (kind, cells) = match array.data_type() {
            DataType::Null => return Some((None, Self::Nulls)),
            DataType::Int64 => (KeyKind::I64, integers::<Int64Type>(array)?),
            DataType::Timestamp(ArrowTimeUnit::Second, Some(_)) =>
                (KeyKind::Instant(TimeUnit::Second), integers::<TimestampSecondType>(array)?),
            DataType::Timestamp(ArrowTimeUnit::Millisecond, Some(_)) =>
                (KeyKind::Instant(TimeUnit::Millisecond), integers::<TimestampMillisecondType>(array)?),
            DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(_)) =>
                (KeyKind::Instant(TimeUnit::Microsecond), integers::<TimestampMicrosecondType>(array)?),
            DataType::Timestamp(ArrowTimeUnit::Nanosecond, Some(_)) =>
                (KeyKind::Instant(TimeUnit::Nanosecond), integers::<TimestampNanosecondType>(array)?),
            DataType::Boolean => (KeyKind::Bool, Self::Bool(array.as_any().downcast_ref()?)),
            DataType::Utf8 => (KeyKind::Utf8, Self::Utf8(array.as_any().downcast_ref()?)),
            DataType::Binary => (KeyKind::Binary, Self::Binary(array.as_any().downcast_ref()?)),
            _ => return None,
        };
        if logical.is_some_and(|logical| KeyKind::of(logical) != Some(kind)) { return None; }
        Some((Some(kind), cells))
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`bind` admits a column only with a value for each row of its page.")]
    pub(crate) fn cell(self, row: usize) -> KeyCell<'a> {
        match self {
            Self::Nulls => KeyCell::Null,
            Self::I64(_, Some(nulls)) if nulls.is_null(row) => KeyCell::Null,
            Self::I64(values, _) => KeyCell::I64(values[row]),
            Self::Bool(array) if array.is_null(row) => KeyCell::Null,
            Self::Bool(array) => KeyCell::Bool(array.value(row)),
            Self::Utf8(array) if array.is_null(row) => KeyCell::Null,
            Self::Utf8(array) => KeyCell::Bytes(array.value(row).as_bytes()),
            Self::Binary(array) if array.is_null(row) => KeyCell::Null,
            Self::Binary(array) => KeyCell::Bytes(array.value(row)),
        }
    }
}

fn integers<T: ArrowPrimitiveType<Native = i64>>(array: &dyn Array) -> Option<KeyColumn<'_>> {
    words::<T>(array).map(|(values, nulls)| KeyColumn::I64(values, nulls))
}

/// The array of a column that is `len` flat cells of its declared type, and its logical type.
pub(crate) fn flat(column: &Column, len: usize) -> Option<(&dyn Array, Option<&LogicalType>)> {
    let Column::Arrow { array, field, logical } = column else { return None };
    if array.len() != len || array.data_type() != field.data_type() || !field.metadata().is_empty() { return None; }
    let logical = logical.as_ref();
    if logical.is_some_and(|logical| matches!(without_nullability(logical), LogicalType::Nothing)) { return None; }
    Some((array.as_ref(), logical))
}

/// The values of a primitive array, and its nulls when it has any.
pub(crate) fn words<T: ArrowPrimitiveType>(array: &dyn Array) -> Option<(&[T::Native], Option<&NullBuffer>)> {
    let array = array.as_any().downcast_ref::<PrimitiveArray<T>>()?;
    Some((array.values(), array.nulls().filter(|nulls| nulls.null_count() > 0)))
}
