//! The key cells of a flat Arrow column, read without a `Value`.
//!
//! A grouping and an equi-join bind their key columns here, so both read one cell for a row and give it one hash. Two
//! columns of one [`KeyKind`] hold equal keys exactly where their cells are equal. A column of any other layout does not
//! bind, and its reader takes the general path.

use std::{num::NonZeroU32, sync::Arc};

use arrow_array::types::{
    ArrowPrimitiveType, Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::{Array, BinaryArray, BooleanArray, PrimitiveArray, StringArray};
use arrow_buffer::NullBuffer;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchWork, Column, ColumnBatch, SelectedColumn, SelectedRows, StoredVector};
use rtdb_storage_encoding::column_type::ColumnKind;
use rtdb_storage_encoding::logical::{LogicalType, TimeUnit};

pub(crate) use super::key_kind::KeyKind;
use super::arrow_window::ArrowWindow;
use super::{key_kind, slot_table};
use super::reduction::without_nullability;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binding;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flat_keys_step;
pub(crate) use cell::KeyCell;
use flat_keys_step as step;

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
        step::place_word(number).and_then(NonZeroU32::new).map(Self)
    }

    #[inline]
    pub(crate) fn number(self) -> usize { step::place_number(self.0.get()) }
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
        Self::from_flat(array, logical)
    }

    pub(crate) fn bind_source(source: Option<&'a StoredVector>) -> Option<(Option<KeyKind>, Self)> {
        let Some((array, field, logical, _)) = source else { return Some((None, Self::Nulls)) };
        let (array, logical) = flat_layout(array.as_ref(), field, logical.as_ref(), array.len())?;
        Self::from_flat(array, logical)
    }

    pub(crate) fn from_flat(array: &'a dyn Array, logical: Option<&LogicalType>) -> Option<(Option<KeyKind>, Self)> {
        let column = ColumnKind::of(array.data_type())?;
        let Some(kind) = binding::physical(column)? else { return Some((None, Self::Nulls)); };
        let cells = Self::reader(kind, array)?;
        if !step::kind_stands(logical.map(|logical| binding::agrees(kind, KeyKind::of(logical)))) { return None; }
        Some((Some(kind), cells))
    }

    fn reader(kind: KeyKind, array: &'a dyn Array) -> Option<Self> {
        // Each reader takes an array of its own type and no other.
        Some(match kind {
            KeyKind::I64 => integers::<Int64Type>(array)?,
            KeyKind::Instant(TimeUnit::Second) => integers::<TimestampSecondType>(array)?,
            KeyKind::Instant(TimeUnit::Millisecond) => integers::<TimestampMillisecondType>(array)?,
            KeyKind::Instant(TimeUnit::Microsecond) => integers::<TimestampMicrosecondType>(array)?,
            KeyKind::Instant(TimeUnit::Nanosecond) => integers::<TimestampNanosecondType>(array)?,
            KeyKind::Bool => Self::Bool(array.as_any().downcast_ref()?),
            KeyKind::Utf8 => Self::Utf8(array.as_any().downcast_ref()?),
            KeyKind::Binary => Self::Binary(array.as_any().downcast_ref()?),
        })
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`bind` admits a column only with a value for each row of its page.")]
    pub(crate) fn cell(self, row: usize) -> KeyCell<'a> {
        let validity = |mask: Option<&NullBuffer>| mask.map(|bits| bits.is_valid(row));
        match self {
            Self::Nulls => KeyCell::Null,
            Self::I64(values, mask) => step::read_cell_step(validity(mask), KeyCell::Null, || KeyCell::I64(values[row])),
            Self::Bool(array) => step::read_cell_step(validity(array.nulls()), KeyCell::Null, || KeyCell::Bool(array.value(row))),
            Self::Utf8(array) => step::read_cell_step(validity(array.nulls()), KeyCell::Null, || KeyCell::Bytes(array.value(row).as_bytes())),
            Self::Binary(array) => step::read_cell_step(validity(array.nulls()), KeyCell::Null, || KeyCell::Bytes(array.value(row))),
        }
    }
}

fn integers<T: ArrowPrimitiveType<Native = i64>>(array: &dyn Array) -> Option<KeyColumn<'_>> {
    words::<T>(array).map(|(values, nulls)| KeyColumn::I64(values, nulls))
}

/// The key of one logical row belongs to its source array at the selected offset.
#[derive(Clone, Copy)]
pub(crate) enum KeyView<'a, T> {
    Direct(T),
    Selected(&'a SelectedRows, &'a [T]),
}

impl<T: Copy> KeyView<'_, T> {
    #[inline]
    #[allow(clippy::indexing_slicing, clippy::expect_used, reason = "Binding covered each selected cell and its source.")]
    pub(crate) fn at(self, row: usize) -> (T, usize) {
        match self {
            Self::Direct(reader) => (reader, row),
            Self::Selected(cells, columns) => {
                let (source, offset) = match cells {
                    SelectedRows::Picks(picks) => picks[row],
                    cells => cells.get(row).expect("a bound selection covers the batch"),
                };
                (columns[source], offset)
            }
        }
    }

    fn selected_range(self) -> Option<(T, std::ops::Range<usize>)> {
        let Self::Selected(cells, columns) = self else { return None };
        let (source, rows) = cells.contiguous(0..cells.len())?;
        if rows.len() != cells.len() { return None; }
        Some((*columns.get(source)?, rows))
    }

    pub(crate) fn run(self) -> Option<(T, usize)> {
        match self {
            Self::Direct(reader) => Some((reader, 0)),
            Self::Selected(..) => self.selected_range().map(|(reader, rows)| (reader, rows.start)),
        }
    }
}

impl<'a> KeyView<'a, KeyColumn<'a>> {
    #[inline]
    pub(crate) fn cell(self, row: usize) -> KeyCell<'a> {
        let (reader, offset) = self.at(row);
        reader.cell(offset)
    }

    /// Integer and instant keys can skip address translation for the whole run.
    pub(crate) fn integer_span(self) -> Option<(&'a [i64], Option<ArrowWindow<&'a NullBuffer>>)> {
        let (values, nulls, first) = match self {
            Self::Direct(KeyColumn::I64(values, nulls)) => (values, nulls, 0),
            Self::Selected(..) => {
                let (KeyColumn::I64(values, nulls), rows) = self.selected_range()? else { return None };
                (values.get(rows.clone())?, nulls, rows.start)
            }
            Self::Direct(_) => return None,
        };
        let validity = match nulls {
            None => None,
            Some(nulls) => Some(ArrowWindow::validity(nulls, first, values.len())?),
        };
        Some((values, validity))
    }

    /// Direct or contiguous text/binary keys can walk offsets and values without per-row dispatch.
    pub(crate) fn byte_span(self) -> Option<(&'a [i32], &'a [u8], Option<ArrowWindow<&'a NullBuffer>>)> {
        let (offsets, values, nulls, first, len) = match self {
            Self::Direct(KeyColumn::Utf8(array)) => (
                array.value_offsets(),
                array.value_data(),
                array.nulls().filter(|n| n.null_count() != 0),
                0,
                array.len(),
            ),
            Self::Direct(KeyColumn::Binary(array)) => (
                array.value_offsets(),
                array.value_data(),
                array.nulls().filter(|n| n.null_count() != 0),
                0,
                array.len(),
            ),
            Self::Selected(..) => match self.selected_range()? {
                (KeyColumn::Utf8(array), rows) => (
                    array.value_offsets().get(rows.start..rows.end.checked_add(1)?)?,
                    array.value_data(),
                    array.nulls().filter(|n| n.null_count() != 0),
                    rows.start,
                    rows.len(),
                ),
                (KeyColumn::Binary(array), rows) => (
                    array.value_offsets().get(rows.start..rows.end.checked_add(1)?)?,
                    array.value_data(),
                    array.nulls().filter(|n| n.null_count() != 0),
                    rows.start,
                    rows.len(),
                ),
                _ => return None,
            },
            Self::Direct(_) => return None,
        };
        let validity = match nulls {
            None => None,
            Some(nulls) => Some(ArrowWindow::validity(nulls, first, len)?),
        };
        Some((offsets, values, validity))
    }
}

/// Temporary bindings of selected sources for one projection. Direct keys need no source slots.
pub(crate) enum SourceReaders<T> {
    Inline([T; 4]),
    Wide { readers: Vec<T>, _funding: Arc<MemoryReservation> },
}

impl<T: Copy> SourceReaders<T> {
    pub(crate) fn for_keys(batch: &ColumnBatch, positions: &[usize], empty: T, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let count = positions.iter().try_fold(0usize, |total, &at| match batch.columns.get(at)? {
            Column::Arrow { .. } => Some(total),
            Column::Selected(column) => total.checked_add(column.sources.len()),
        })?;
        if count <= 4 { return Some(Self::Inline([empty; 4])); }
        let funding = memory.try_reserve(count.checked_mul(size_of::<T>())?)?;
        Some(Self::Wide { readers: vec![empty; count], _funding: funding })
    }

    /// Check every key before admitting a row. A failed binding leaves the whole batch for the general path.
    pub(crate) fn bind<'a, 'b: 'a>(
        &'a mut self, batch: &'b ColumnBatch, positions: &[usize], views: &mut [KeyView<'a, T>],
        work: &(impl BatchWork + ?Sized), direct: impl Fn(usize, &'b Column) -> Option<T>,
        selected: impl Fn(usize, Option<&'b StoredVector>) -> Option<T>,
    ) -> rtdb_value::error::Result<bool> {
        if positions.len() != views.len() { return Ok(false); }
        let mut readers = match self {
            Self::Inline(readers) => &mut readers[..],
            Self::Wide { readers, .. } => &mut readers[..],
        };
        for (i, (&at, view)) in positions.iter().zip(views).enumerate() {
            *view = match batch.columns.get(at) {
                Some(column @ Column::Arrow { .. }) => {
                    let Some(reader) = direct(i, column) else { return Ok(false) };
                    KeyView::Direct(reader)
                }
                Some(Column::Selected(column)) => {
                    let Some((sources, rest)) = readers.split_at_mut_checked(column.sources.len()) else { return Ok(false) };
                    readers = rest;
                    for (n, (source, reader)) in column.sources.iter().zip(sources.iter_mut()).enumerate() {
                        work.check_cancelled_at(n)?;
                        let Some(key) = selected(i, source.as_ref()) else { return Ok(false) };
                        *reader = key;
                    }
                    if !covered_selected_rows(column, batch.len, work)? { return Ok(false); }
                    KeyView::Selected(&column.cells, sources)
                }
                None => return Ok(false),
            };
        }
        Ok(true)
    }
}

/// Every selected address must be known before a batch can take the flat reader.
pub(crate) fn covered_selected_rows(
    selected: &SelectedColumn, rows: usize, work: &(impl BatchWork + ?Sized),
) -> rtdb_value::error::Result<bool> {
    if selected.cells.len() != rows { return Ok(false); }
    let covered = |(source, offset): (usize, usize)| {
        selected.sources.get(source).is_some_and(|vector| {
            vector.as_ref().is_none_or(|(array, ..)| offset < array.len())
        })
    };
    match &selected.cells {
        rtdb_columnar::SelectedRows::Span(span) => return Ok(rows == 0 || covered((0, span.end - 1))),
        rtdb_columnar::SelectedRows::Picks(picks) => for chunk in picks.chunks(1024) {
            work.check_cancelled()?;
            if !chunk.iter().copied().all(covered) { return Ok(false); }
        },
        cells => for row in 0..rows {
            work.check_cancelled_at(row)?;
            if !cells.get(row).is_some_and(covered) { return Ok(false); }
        },
    }
    Ok(true)
}

/// The array of a column that is `len` flat cells of its declared type, and its logical type.
pub(crate) fn flat(column: &Column, len: usize) -> Option<(&dyn Array, Option<&LogicalType>)> {
    let Column::Arrow { array, field, logical } = column else { return None };
    flat_layout(array.as_ref(), field, logical.as_ref(), len)
}

pub(crate) fn flat_layout<'a>(
    array: &'a dyn Array, field: &arrow_schema::Field, logical: Option<&'a LogicalType>, len: usize,
) -> Option<(&'a dyn Array, Option<&'a LogicalType>)> {
    admits(array.len(), array.data_type(), field, logical, len).then_some((array, logical))
}

pub(crate) fn flat_window(column: &Column, len: usize) -> Option<(ArrowWindow<&dyn Array>, Option<&LogicalType>)> {
    let (array, field, logical) = ArrowWindow::column(column)?;
    admits(array.len(), array.data_type(), field, logical, len).then_some((array, logical))
}

fn admits(
    rows: usize, ty: &arrow_schema::DataType, field: &arrow_schema::Field, logical: Option<&LogicalType>, len: usize,
) -> bool {
    step::is_flat(rows, len, ty == field.data_type(), field.metadata().len())
        && step::holds_cells(logical.map(|logical| matches!(without_nullability(logical), LogicalType::Nothing)))
}

/// The values of a primitive array, and its nulls when it has any.
pub(crate) fn words<T: ArrowPrimitiveType>(array: &dyn Array) -> Option<(&[T::Native], Option<&NullBuffer>)> {
    let array = array.as_any().downcast_ref::<PrimitiveArray<T>>()?;
    Some((array.values(), array.nulls().filter(|nulls| step::reads_nulls(nulls.null_count()))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_declaration_and_an_unsupported_declaration_bind_differently() {
        use std::sync::Arc;
        use rtdb_storage_encoding::logical::ScalarType;

        let column = |logical| Column::Arrow {
            array: Arc::new(arrow_array::Int64Array::from(vec![23])),
            field: Arc::new(arrow_schema::Field::new("key", arrow_schema::DataType::Int64, false)),
            logical,
        };
        for logical in [None, Some(LogicalType::Scalar(ScalarType::I64))] {
            let source = column(logical);
            let (kind, reader) = KeyColumn::bind(&source, 1).unwrap();
            assert_eq!(kind, Some(KeyKind::I64));
            assert_eq!(reader.cell(0), KeyCell::I64(23));
        }
        for logical in [LogicalType::Scalar(ScalarType::I32), LogicalType::Scalar(ScalarType::Bool), LogicalType::Nothing] {
            assert!(KeyColumn::bind(&column(Some(logical)), 1).is_none());
        }
        assert!(matches!(KeyColumn::bind(&Column::empty(), 0), Some((None, KeyColumn::Nulls))));
    }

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
        assert_eq!(KeyCell::I64(-1).hash(), super::super::slot_table::word_hash(u64::MAX));
        assert!(step::is_flat(0, 0, true, 0));
        assert!(!step::is_flat(1, 2, true, 0));
        assert!(!step::is_flat(1, 1, false, 0));
        assert!(!step::is_flat(1, 1, true, 1));
    }

    #[test]
    fn masks_and_supplied_types_can_each_refuse_a_direct_read() {
        let mask = NullBuffer::from(vec![false, true]);
        let values = [11, 12];
        let column = KeyColumn::I64(&values, Some(&mask));
        assert_eq!(column.cell(0), KeyCell::Null);
        assert_eq!(column.cell(1), KeyCell::I64(12));
        assert_eq!(KeyColumn::I64(&values, None).cell(0), KeyCell::I64(11));
        assert!(!step::reads_nulls(0));
        assert!(step::reads_nulls(1));
        assert!(step::kind_stands(None) && step::holds_cells(None));
        assert!(step::kind_stands(Some(true)) && step::holds_cells(Some(false)));
        assert!(!step::kind_stands(Some(false)));
        assert!(!step::holds_cells(Some(true)));
        assert_eq!(step::place_number(0), u32::MAX as usize);
    }
}
