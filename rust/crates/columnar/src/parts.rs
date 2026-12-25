//! Takes Arrow arrays apart into the plain slices that [`crate::page`] judges.
//!
//! These functions pass on what Arrow's accessors give. What does not fit together is refused by the page's check and
//! becomes an error here.

use std::ops::Range;

use arrow_array::{Array, ArrowPrimitiveType, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, GenericByteArray, ListArray, MapArray, PrimitiveArray, types::ByteArrayType};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;
use rtdb_value::error::{Anomaly, Result};

use crate::page::{Bits, Flaw, Page, Texts, fixed_span, row_span};

fn refused(flaw: Flaw) -> Anomaly {
    Anomaly::from_code(crate::errors::ARRAY_LAYOUT, match flaw {
        Flaw::ShortBits => "An Arrow bitmap ends before its last bit",
        Flaw::NullCount => "An Arrow array has another count of null bits than of rows",
        Flaw::Offsets => "The offsets of an Arrow array fall or leave its values",
    })
}

fn valid(nulls: Option<&NullBuffer>) -> Result<Option<Bits<'_>>> {
    nulls.map(|nulls| Bits::check(nulls.validity(), nulls.offset(), nulls.len())).transpose().map_err(refused)
}

/// The rows of a column of fixed width.
pub fn page<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>) -> Result<Page<'_, T::Native>> {
    Page::check(array.values(), valid(array.nulls())?).map_err(refused)
}

/// The rows `rows` of a column of texts or binary values. Only the offsets of these rows are judged.
pub fn texts<T: ByteArrayType<Offset = i32>>(array: &GenericByteArray<T>, rows: Range<usize>) -> Result<Texts<'_>> {
    let offsets = rows.end.checked_add(1).and_then(|end| array.value_offsets().get(rows.start..end)).ok_or_else(layout)?;
    let nulls = array.nulls().map(|nulls| Bits::check(nulls.validity(), nulls.offset(), nulls.len())
        .and_then(|bits| bits.slice(rows.start, rows.end).ok_or(Flaw::NullCount))).transpose().map_err(refused)?;
    Texts::check(offsets, array.value_data(), nulls).map_err(refused)
}

/// The value of a row that is no null.
pub(crate) fn cell<T: ArrowPrimitiveType>(array: &dyn Array, row: usize) -> Result<T::Native> {
    page(cast::<PrimitiveArray<T>>(array)?)?.get(row).flatten().ok_or_else(layout)
}

/// The value of a row that is no null.
pub(crate) fn flag(array: &dyn Array, row: usize) -> Result<bool> {
    let bits = cast::<BooleanArray>(array)?.values();
    Bits::check(bits.values(), bits.offset(), bits.len()).map_err(refused)?.get(row).ok_or_else(layout)
}

/// The bytes of a row of a text or binary column. Those of a null row are what its offsets name.
pub(crate) fn bytes<T: ByteArrayType<Offset = i32>>(array: &dyn Array, row: usize) -> Result<&[u8]> {
    let array = cast::<GenericByteArray<T>>(array)?;
    let bytes = array.value_data();
    row_span(array.value_offsets(), row, bytes.len()).and_then(|span| bytes.get(span)).ok_or_else(layout)
}

/// The bytes of a row whose width is that of its column.
pub(crate) fn fixed_bytes(array: &dyn Array, row: usize) -> Result<&[u8]> {
    let array = cast::<FixedSizeBinaryArray>(array)?;
    let bytes = array.value_data();
    fixed_span(row, width(array.value_length())?, bytes.len()).and_then(|span| bytes.get(span)).ok_or_else(layout)
}

/// The array that holds the children of a list, a fixed-size list or a map, and where those of `row` stand in it.
pub(crate) fn children(array: &dyn Array, row: usize) -> Result<(&dyn Array, Range<usize>)> {
    let (values, span): (&dyn Array, _) = match array.data_type() {
        DataType::List(_) => {
            let list = cast::<ListArray>(array)?;
            (list.values().as_ref(), row_span(list.value_offsets(), row, list.values().len()))
        }
        DataType::FixedSizeList(..) => {
            let list = cast::<FixedSizeListArray>(array)?;
            (list.values().as_ref(), fixed_span(row, width(list.value_length())?, list.values().len()))
        }
        DataType::Map(..) => {
            let map = cast::<MapArray>(array)?;
            (map.entries(), row_span(map.value_offsets(), row, map.entries().len()))
        }
        _ => return Err(layout()),
    };
    Ok((values, span.ok_or_else(layout)?))
}

fn width(width: i32) -> Result<usize> { usize::try_from(width).map_err(|_| layout()) }

fn cast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout) }

fn layout() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }
