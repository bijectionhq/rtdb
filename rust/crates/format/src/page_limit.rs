//! How large a page of a file becomes, and how large a row is on it.
//!
//! A read decodes a page whole, whatever it wants of it, and its budget must hold the page then. So the bytes of a page are
//! bound to the smallest budget that a read has.

use std::ops::Range;

use arrow_array::{
    Array, FixedSizeListArray, GenericByteArray, ListArray, MapArray, RecordBatch, RunArray, StructArray, UnionArray,
    types::{BinaryType, ByteArrayType, Int16Type, Int32Type, Int64Type, LargeBinaryType, LargeUtf8Type, RunEndIndexType, Utf8Type},
};
use arrow_buffer::ArrowNativeType;
use arrow_schema::{DataType, UnionMode};
use rtdb_value::error::{Anomaly, Result};

use crate::trie::PageLimit;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod footprint;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_limit_step;

/// The smallest budget that a read of files has: the views of a cut on a placed node share it.
pub const SMALLEST_READ_BUDGET: usize = 64 << 20;
/// A read of an uncompressed page reserves twice its bytes and an overhead, and of a compressed one at most about nine times.
/// The rest is for what the read holds beside.
const PAGES_IN_A_READ_BUDGET: usize = 16;
/// The bytes at which a page ends.
pub const PAGE_BYTES: usize = SMALLEST_READ_BUDGET / PAGES_IN_A_READ_BUDGET;

/// What a row has on a page beside its document, its key and its evidence: its id, times, positions and marks.
pub(crate) const HEADER_BYTES: usize = 160;
/// The type id and the offset of an entry of a dense union.
const UNION_ENTRY_BYTES: usize = size_of::<i8>() + size_of::<i32>();

impl PageLimit {
    /// Pages of at most `rows` rows and [`PAGE_BYTES`] bytes.
    pub const fn of_rows(rows: usize) -> Self { Self { rows, bytes: PAGE_BYTES } }
}

/// The bytes that row `row` of `page` takes on a page.
pub fn row_bytes(page: &RecordBatch, row: usize) -> Result<usize> {
    page.columns().iter().try_fold(0usize, |bytes, column| add(bytes, cell_bytes(column.as_ref(), row)?))
}

/// The bytes that the cell at `row` of `array` takes on a page. A value that a run repeats counts in full.
pub(crate) fn cell_bytes(array: &dyn Array, row: usize) -> Result<usize> {
    span_bytes(array, row..add(row, 1)?)
}

fn span_bytes(array: &dyn Array, rows: Range<usize>) -> Result<usize> {
    let (count, marks) = footprint::span(rows.start, rows.end, array.len()).ok_or_else(outside)?;
    let values = match array.data_type() {
        DataType::Null => return Ok(0),
        DataType::Boolean => marks,
        DataType::Utf8 => text_bytes::<Utf8Type>(array, rows)?,
        DataType::Binary => text_bytes::<BinaryType>(array, rows)?,
        DataType::LargeUtf8 => text_bytes::<LargeUtf8Type>(array, rows)?,
        DataType::LargeBinary => text_bytes::<LargeBinaryType>(array, rows)?,
        _ => nested_bytes(array, count, rows)?,
    };
    add(marks, values)
}

/// The bytes of what is neither text nor a mark alone.
fn nested_bytes(array: &dyn Array, count: usize, rows: Range<usize>) -> Result<usize> {
    match array.data_type() {
        DataType::Struct(_) => struct_bytes(cast(array)?, rows),
        DataType::List(_) => {
            let list = cast::<ListArray>(array)?;
            list_bytes(list.value_offsets(), list.values().as_ref(), rows)
        }
        DataType::Map(_, _) => {
            let map = cast::<MapArray>(array)?;
            list_bytes(map.value_offsets(), map.entries(), rows)
        }
        DataType::FixedSizeList(_, width) => item_bytes(cast(array)?, *width, rows),
        DataType::Union(_, UnionMode::Dense) => union_bytes(cast(array)?, count, rows),
        DataType::RunEndEncoded(ends, _) => encoded_bytes(array, ends.data_type(), rows),
        kind => flat_bytes(array, kind, count, rows.start),
    }
}

fn flat_bytes(array: &dyn Array, kind: &DataType, count: usize, start: usize) -> Result<usize> {
    if let DataType::FixedSizeBinary(width) = kind {
        return times(count, declared(*width)?);
    }
    match kind.primitive_width() {
        Some(width) => times(count, width),
        None => array.slice(start, count).to_data().get_slice_memory_size().map_err(|_| outside()),
    }
}

fn struct_bytes(fields: &StructArray, rows: Range<usize>) -> Result<usize> {
    fields.columns().iter().try_fold(0usize, |bytes, column| add(bytes, span_bytes(column.as_ref(), rows.clone())?))
}

fn list_bytes(offsets: &[i32], values: &dyn Array, rows: Range<usize>) -> Result<usize> {
    let count = rows.len();
    entries(count, size_of::<i32>(), span_bytes(values, between(offsets, rows)?)?)
}

fn item_bytes(list: &FixedSizeListArray, width: i32, rows: Range<usize>) -> Result<usize> {
    let (first, past) = page_limit_step::item_span(rows.start, rows.end, declared(width)?).ok_or_else(outside)?;
    span_bytes(list.values().as_ref(), first..past)
}

fn union_bytes(union: &UnionArray, count: usize, mut rows: Range<usize>) -> Result<usize> {
    rows.try_fold(times(count, UNION_ENTRY_BYTES)?, |bytes, row| {
        add(bytes, cell_bytes(union.child(union.type_id(row)).as_ref(), union.value_offset(row))?)
    })
}

fn encoded_bytes(array: &dyn Array, ends: &DataType, rows: Range<usize>) -> Result<usize> {
    match ends {
        DataType::Int16 => run_bytes::<Int16Type>(array, rows),
        DataType::Int32 => run_bytes::<Int32Type>(array, rows),
        DataType::Int64 => run_bytes::<Int64Type>(array, rows),
        _ => Err(outside()),
    }
}

fn text_bytes<T: ByteArrayType>(array: &dyn Array, rows: Range<usize>) -> Result<usize> {
    let count = rows.len();
    let held = between(cast::<GenericByteArray<T>>(array)?.value_offsets(), rows)?;
    entries(count, size_of::<T::Offset>(), held.len())
}

fn run_bytes<T: RunEndIndexType>(array: &dyn Array, rows: Range<usize>) -> Result<usize> {
    let Some((first, last)) = footprint::run_rows(rows.start, rows.end) else { return Ok(0); };
    let runs = cast::<RunArray<T>>(array)?;
    let (start, end) = page_limit_step::through(runs.get_physical_index(first), runs.get_physical_index(last)).ok_or_else(outside)?;
    let held = start..end;
    entries(held.len(), size_of::<T::Native>(), span_bytes(runs.values().as_ref(), held)?)
}

/// What the entries `rows` hold of the values that `offsets` parts.
fn between<O: ArrowNativeType>(offsets: &[O], rows: Range<usize>) -> Result<Range<usize>> {
    let (start, end) = offsets.get(rows.start).zip(offsets.get(rows.end)).ok_or_else(outside)?;
    let (first, past) = footprint::offsets(start.as_usize(), end.as_usize()).ok_or_else(outside)?;
    Ok(first..past)
}

fn cast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(outside) }
fn add(left: usize, right: usize) -> Result<usize> { footprint::combined(left, right).ok_or_else(outside) }
fn times(count: usize, width: usize) -> Result<usize> { footprint::fixed(count, width).ok_or_else(outside) }
fn entries(count: usize, width: usize, held: usize) -> Result<usize> {
    page_limit_step::entry_bytes(count, width, held).ok_or_else(outside)
}
fn declared(width: i32) -> Result<usize> { page_limit_step::declared_width(width).ok_or_else(outside) }
fn outside() -> Anomaly { Anomaly::from_code(rtdb_schema_vocab::errors::INVALID_EVENT_DATA, "A row to be weighed does not match its page's layout") }

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Float32Array, Int64Array, StringArray};
    use arrow_schema::{Field, Schema};

    use super::*;

    #[test]
    fn validity_marks_round_up_without_wrapping_the_end_of_the_span() {
        assert_eq!(footprint::span(3, 3, 3), Some((0, 0)));
        assert_eq!(footprint::span(3, 11, 12), Some((8, 1)));
        assert_eq!(footprint::span(3, 12, 12), Some((9, 2)));
        assert_eq!(footprint::span(0, usize::MAX, usize::MAX), Some((usize::MAX, usize::MAX.div_ceil(8))));
        assert_eq!(footprint::span(3, 2, 4), None);
        assert_eq!(footprint::span(0, 5, 4), None);
        assert_eq!(footprint::run_rows(3, 3), None);
        assert_eq!(footprint::run_rows(3, 4), Some((3, 3)));
        assert!(between(&[4_i32, 2], 0..1).is_err());
        assert!(times(usize::MAX, 2).is_err());
        assert!(add(usize::MAX, 1).is_err());
    }

    #[test]
    fn a_page_can_be_read_within_the_smallest_budget() {
        assert_eq!(PAGE_BYTES, 4 << 20);
        assert!(9 * PAGE_BYTES < SMALLEST_READ_BUDGET);
    }

    #[test]
    fn a_list_and_a_run_weigh_their_entries_and_what_these_reach() {
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1), Some(2)]), Some(vec![]), Some(vec![Some(3)])]);
        assert_eq!([0, 1, 2].map(|row| cell_bytes(&list, row).unwrap()), [(1 + 4) + (1 + 8), 1 + 4, (1 + 4) + (1 + 4)]);
        let runs: RunArray<Int32Type> = ["a", "a", "bb"].into_iter().collect();
        assert_eq!([0, 1, 2].map(|row| cell_bytes(&runs, row).unwrap()), [(1 + 4) + (1 + 4 + 1), (1 + 4) + (1 + 4 + 1), (1 + 4) + (1 + 4 + 2)]);
        assert!(cell_bytes(&list, 3).is_err());
    }

    #[test]
    fn a_row_weighs_what_it_holds_and_not_what_its_neighbours_hold() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(1_000), String::new(), "y".repeat(10)]));
        let number: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let item = Arc::new(Field::new("item", DataType::Float32, false));
        let vector: ArrayRef = Arc::new(FixedSizeListArray::new(item, 100, Arc::new(Float32Array::from(vec![0.5; 300])), None));
        let fields = [("text", &text), ("number", &number), ("vector", &vector)]
            .map(|(name, array)| Field::new(name, array.data_type().clone(), true));
        let page = RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), vec![text, number, vector]).unwrap();
        // Each column, and the list's values, have marks for which of their cells are there.
        let fixed = (1 + 4) + (1 + 8) + (1 + 13 + 400);
        assert_eq!(row_bytes(&page, 0).unwrap(), fixed + 1_000);
        assert_eq!(row_bytes(&page, 1).unwrap(), fixed);
        assert_eq!(row_bytes(&page.slice(1, 2), 1).unwrap(), fixed + 10);
        assert!(row_bytes(&page, 3).is_err());
    }
}
