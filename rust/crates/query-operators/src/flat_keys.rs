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
use rtdb_columnar::Column;
use rtdb_value::column_type::ColumnKind;
use rtdb_value::logical::{LogicalType, TimeUnit};

pub(crate) use crate::key_kind::KeyKind;
use crate::key_kind;
use crate::reduction::without_nullability;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell;
pub(crate) use cell::KeyCell;

impl KeyKind {
    pub(crate) fn of(logical: &LogicalType) -> Option<Self> {
        match without_nullability(logical) {
            LogicalType::Scalar(scalar) => key_kind::of_type(scalar),
            _ => None,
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
        cell::place_word(number).and_then(NonZeroU32::new).map(Self)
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
        let column = ColumnKind::of(array.data_type())?;
        if column == ColumnKind::Null { return Some((None, Self::Nulls)); }
        let kind = key_kind::of_column(column)?;
        // Each reader takes an array of its own type and no other.
        let cells = match kind {
            KeyKind::I64 => integers::<Int64Type>(array)?,
            KeyKind::Instant(TimeUnit::Second) => integers::<TimestampSecondType>(array)?,
            KeyKind::Instant(TimeUnit::Millisecond) => integers::<TimestampMillisecondType>(array)?,
            KeyKind::Instant(TimeUnit::Microsecond) => integers::<TimestampMicrosecondType>(array)?,
            KeyKind::Instant(TimeUnit::Nanosecond) => integers::<TimestampNanosecondType>(array)?,
            KeyKind::Bool => Self::Bool(array.as_any().downcast_ref()?),
            KeyKind::Utf8 => Self::Utf8(array.as_any().downcast_ref()?),
            KeyKind::Binary => Self::Binary(array.as_any().downcast_ref()?),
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
    if !cell::plain_layout(array.len(), len, array.data_type() == field.data_type(), field.metadata().len()) {
        return None;
    }
    let logical = logical.as_ref();
    if logical.is_some_and(|logical| matches!(without_nullability(logical), LogicalType::Nothing)) { return None; }
    Some((array.as_ref(), logical))
}

/// The values of a primitive array, and its nulls when it has any.
pub(crate) fn words<T: ArrowPrimitiveType>(array: &dyn Array) -> Option<(&[T::Native], Option<&NullBuffer>)> {
    let array = array.as_any().downcast_ref::<PrimitiveArray<T>>()?;
    Some((array.values(), array.nulls().filter(|nulls| nulls.null_count() > 0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn occupied_places_round_trip_without_using_the_empty_word() {
        for number in [0, 1, u32::MAX as usize - 1] {
            assert_eq!(Place::new(number).map(Place::number), Some(number));
        }
        assert_eq!(Place::new(u32::MAX as usize), None);
        assert_eq!(Place::new(usize::MAX), None);
    }

    #[test]
    fn flat_cells_hash_by_value_and_need_an_unambiguous_layout() {
        let held = b"key".to_vec();
        assert_eq!(KeyCell::Bytes(&held).hash(), KeyCell::Bytes(b"key").hash());
        assert_ne!(KeyCell::Null.hash(), KeyCell::Bool(false).hash());
        assert_ne!(KeyCell::Bool(false).hash(), KeyCell::Bool(true).hash());
        assert_eq!(KeyCell::I64(-1).hash(), crate::slot_table::word_hash(u64::MAX));
        assert!(cell::plain_layout(0, 0, true, 0));
        assert!(!cell::plain_layout(1, 2, true, 0));
        assert!(!cell::plain_layout(1, 1, false, 0));
        assert!(!cell::plain_layout(1, 1, true, 1));
    }
}
