//! The sort order of flat key columns, read without a `Value`.
//!
//! A [`SortColumn`] gives each present cell a word that orders as the cell does. For text and binary cells the word is
//! the first eight bytes, so equal words leave the order to the whole cells.

#[path = "flat_order_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flat_order_step;

use std::cmp::Ordering;

use arrow_array::types::{Float32Type, Float64Type, Int32Type};
use arrow_array::{Array, FixedSizeBinaryArray};
use arrow_buffer::NullBuffer;
use rtdb_columnar::Column;
use {
    rtdb_value::{
        float_order::f64_key,
        lex_native,
    },
    rtdb_scalar::truth::Order,
    rtdb_scalar::key_order,
    rtdb_storage_encoding::{
        logical::LogicalType,
        order::TotalF64,
    },
};

use super::super::flat_keys::{KeyCell, KeyColumn, KeyKind, flat, words};
use super::super::reduction::without_nullability;

pub(super) use super::kind::SortKind;

impl SortKind {
    pub(super) fn of(logical: &LogicalType) -> Option<Self> {
        match without_nullability(logical) {
            LogicalType::Scalar(scalar) => super::kind::sort_kind(scalar),
            _ => None,
        }
    }

    /// Equal words are equal cells.
    #[inline]
    fn is_word(self) -> bool {
        flat_order_step::word_decides(
            matches!(self, Self::Key(KeyKind::Utf8 | KeyKind::Binary)),
            matches!(self, Self::FixedSizeBinary),
        )
    }
}

/// One key of a sort.
#[derive(Clone, Copy)]
pub(super) struct SortKey {
    pub(super) kind: SortKind,
    pub(super) descending: bool,
    pub(super) nulls_first: bool,
}

impl SortKey {
    /// Whether [`Self::words`] alone decides the order.
    #[inline]
    pub(super) fn is_word(self) -> bool { self.kind.is_word() }

    /// The order of two cells by their words. For a kind that is no word, `Equal` decides nothing.
    #[inline]
    pub(super) fn words(self, left: Option<u64>, right: Option<u64>) -> Ordering {
        self.directed(left, right, |left, right| flat_order_step::compare_words(*left, *right).cmp(&0))
    }

    #[inline]
    pub(super) fn cells(self, left: SortColumn<'_>, left_row: usize, right: SortColumn<'_>, right_row: usize) -> Ordering {
        if self.is_word() {
            self.words(left.word(left_row), right.word(right_row))
        } else {
            self.directed(left.bytes(left_row), right.bytes(right_row), |left, right| lex_native::compare(left, right))
        }
    }

    #[inline]
    fn directed<T>(self, left: Option<T>, right: Option<T>, compare: impl FnOnce(&T, &T) -> Ordering) -> Ordering {
        match (&left, &right) {
            (Some(left), Some(right)) => key_order::directed(self.descending, compare(left, right).into()).into(),
            _ => key_order::by_absence(self.nulls_first, left.is_none(), right.is_none()).unwrap_or(Order::Equal).into(),
        }
    }
}

/// The cells of one sort key column.
#[derive(Clone, Copy)]
pub(super) enum SortColumn<'a> {
    Key(KeyColumn<'a>),
    I32(&'a [i32], Option<&'a NullBuffer>),
    F64(&'a [f64], Option<&'a NullBuffer>),
    F32(&'a [f32], Option<&'a NullBuffer>),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
}

impl<'a> SortColumn<'a> {
    /// The cells of a flat column of `len` rows that has this kind or the null type.
    pub(super) fn bind(column: &'a Column, len: usize, kind: SortKind) -> Option<Self> {
        if let Some((held, cells)) = KeyColumn::bind(column, len) {
            return flat_order_step::kind_fits(held.map(|held| SortKind::Key(held) == kind)).then_some(Self::Key(cells));
        }
        let (array, logical) = flat(column, len)?;
        if !flat_order_step::kind_fits(logical.map(|logical| SortKind::of(logical) == Some(kind))) { return None; }
        match kind {
            SortKind::Key(_) => None,
            SortKind::I32 => words::<Int32Type>(array).map(|(values, nulls)| Self::I32(values, nulls)),
            SortKind::F64 => words::<Float64Type>(array).map(|(values, nulls)| Self::F64(values, nulls)),
            SortKind::F32 => words::<Float32Type>(array).map(|(values, nulls)| Self::F32(values, nulls)),
            SortKind::FixedSizeBinary => array.as_any().downcast_ref().map(Self::FixedSizeBinary),
        }
    }

    /// The ordering word of a cell, or `None` for NULL.
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`bind` admits a column only with a value for each row of its page.")]
    pub(super) fn word(self, row: usize) -> Option<u64> {
        use rtdb_storage_encoding::signed_word::signed_order;
        let present = |nulls: Option<&NullBuffer>| flat_order_step::present(nulls.map(|nulls| nulls.is_valid(row)));
        match self {
            Self::Key(column) => key_word(column.cell(row)),
            Self::I32(values, nulls) => present(nulls).then(|| signed_order(flat_order_step::widen(values[row]))),
            Self::F64(values, nulls) => present(nulls).then(|| f64_key(TotalF64::new(values[row]).get())),
            Self::F32(values, nulls) => present(nulls).then(|| f64_key(TotalF64::new(f64::from(values[row])).get())),
            Self::FixedSizeBinary(array) => fixed_bytes(array, row).map(first_word),
        }
    }

    /// The bytes of a text or binary cell, or `None` for NULL.
    #[inline]
    #[allow(clippy::unreachable, reason = "`SortKey::cells` reads bytes only of a kind that is not a word.")]
    fn bytes(self, row: usize) -> Option<&'a [u8]> {
        match self {
            Self::Key(column) => match column.cell(row) {
                KeyCell::Null => None,
                KeyCell::Bytes(bytes) => Some(bytes),
                KeyCell::I64(_) | KeyCell::Bool(_) => unreachable!("a word kind orders by its words"),
            },
            Self::FixedSizeBinary(array) => fixed_bytes(array, row),
            Self::I32(..) | Self::F64(..) | Self::F32(..) => unreachable!("a word kind orders by its words"),
        }
    }
}

#[inline]
fn fixed_bytes(array: &FixedSizeBinaryArray, row: usize) -> Option<&[u8]> {
    flat_order_step::present(array.nulls().map(|nulls| nulls.is_valid(row))).then(|| array.value(row))
}

#[inline]
fn key_word(cell: KeyCell<'_>) -> Option<u64> {
    match cell {
        KeyCell::Null => None,
        KeyCell::I64(value) => Some(rtdb_storage_encoding::signed_word::signed_order(value)),
        KeyCell::Bool(value) => Some(flat_order_step::boolean_word(value)),
        KeyCell::Bytes(bytes) => Some(first_word(bytes)),
    }
}

/// The first eight bytes, filled up with zeros. Two texts whose words differ order as the words do.
#[inline]
fn first_word(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(flat_order_step::prefix(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::{ScalarType, TimeUnit};

    #[test]
    fn sort_admission_preserves_scalar_width_and_instant_resolution() {
        let kind = |scalar| SortKind::of(&LogicalType::Maybe(Box::new(LogicalType::Scalar(scalar))));
        assert_eq!(kind(ScalarType::F32), Some(SortKind::F32));
        assert_eq!(kind(ScalarType::F64), Some(SortKind::F64));
        assert_eq!(kind(ScalarType::I32), Some(SortKind::I32));
        assert_eq!(kind(ScalarType::I64), Some(SortKind::Key(KeyKind::I64)));
        assert_eq!(kind(ScalarType::FixedSizeBinary(16)), Some(SortKind::FixedSizeBinary));
        assert_eq!(kind(ScalarType::Timestamp { unit: TimeUnit::Second, timezone: None }), None);
        let unit = TimeUnit::Nanosecond;
        assert_eq!(kind(ScalarType::Timestamp { unit, timezone: Some("UTC".into()) }), Some(SortKind::Key(KeyKind::Instant(unit))));
        assert_eq!(kind(ScalarType::U64), None);
        assert_eq!(SortKind::of(&LogicalType::Null), None);
    }

    #[test]
    fn a_tied_word_keeps_the_suffix_in_both_directions() {
        let array = arrow_array::StringArray::from(vec!["abcdefghz", "abcdefgha"]);
        let column = SortColumn::Key(KeyColumn::Utf8(&array));
        assert_eq!(column.word(0), Some(u64::from_be_bytes(*b"abcdefgh")));
        assert_eq!(column.word(0), column.word(1));
        for descending in [false, true] {
            let key = SortKey { kind: SortKind::Key(KeyKind::Utf8), descending, nulls_first: false };
            assert_eq!(key.cells(column, 0, column, 1), if descending { Ordering::Less } else { Ordering::Greater });
        }
    }

    #[test]
    fn a_word_never_contradicts_the_order_of_its_bytes() {
        let texts: [&[u8]; 9] = [b"", b"\0", b"a", b"a\0", b"abcdefgh", b"abcdefghi", b"abcdefgi", b"\x7f", b"\xff\x80"];
        for left in texts {
            for right in texts {
                let by_word = first_word(left).cmp(&first_word(right));
                assert!(by_word == Ordering::Equal || by_word == left.cmp(right), "{left:?} {right:?}");
            }
        }
    }

    #[test]
    fn a_direction_turns_values_and_leaves_nulls_in_place() {
        for descending in [false, true] {
            for nulls_first in [false, true] {
                let key = SortKey { kind: SortKind::I32, descending, nulls_first };
                assert_eq!(key.words(Some(1), Some(2)) == Ordering::Less, !descending);
                assert_eq!(key.words(None, Some(2)) == Ordering::Less, nulls_first);
                assert_eq!(key.words(Some(2), None) == Ordering::Less, !nulls_first);
                assert_eq!(key.words(None, None), Ordering::Equal);
            }
        }
    }
}
