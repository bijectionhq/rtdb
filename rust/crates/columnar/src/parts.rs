//! Takes Arrow arrays apart into the plain slices that [`crate::page`] judges.
//!
//! These functions pass on what Arrow's accessors give. What does not fit together is refused by the page's check and
//! becomes an error here.

use std::{ops::Range, sync::Arc};

use arrow_array::{Array, ArrowPrimitiveType, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, GenericByteArray, ListArray, MapArray, PrimitiveArray, UnionArray, types::ByteArrayType};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, UnionFields};
use rtdb_value::error::{Anomaly, Result};

use crate::page::{Bits, Flaw, Page, Texts, fixed_span, leg_row, long_row_span, row_span};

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

/// The rows `rows` of a column of texts or binary values. Only the offsets of these rows are judged, and
/// never whether the bytes of a text are UTF-8.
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

/// [`bytes`] where the offsets have 64 bits.
pub(crate) fn long_bytes<T: ByteArrayType<Offset = i64>>(array: &dyn Array, row: usize) -> Result<&[u8]> {
    let array = cast::<GenericByteArray<T>>(array)?;
    let bytes = array.value_data();
    long_row_span(array.value_offsets(), row, bytes.len()).and_then(|span| bytes.get(span)).ok_or_else(layout)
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

/// The leg that a row of a union names, and the row of the leg where its cell stands.
pub(crate) fn union_row(union: &UnionArray, row: usize) -> Result<(i8, usize)> {
    let held = |id: i8| union.fields().iter().any(|(leg, _)| leg == id).then(|| union.child(id).len());
    leg_row(union.type_ids(), union.offsets().map(|offsets| &offsets[..]), row, held).ok_or_else(layout)
}

/// How many ids lie at or below the greatest id of `legs`.
pub(crate) fn id_count(legs: &UnionFields) -> usize { legs.iter().map(|(id, _)| id as usize + 1).max().unwrap_or(0) }

/// What stands at the id of each leg, in the order of the legs.
pub(crate) fn by_leg<T: Default>(legs: &UnionFields, mut by_id: Vec<T>) -> Vec<T> {
    legs.iter().map(|(id, _)| by_id.get_mut(id as usize).map(std::mem::take).unwrap_or_default()).collect()
}

/// A cell of a union, seen in its leg.
pub(crate) struct Leg<'f, 'a> {
    pub(crate) id: i8,
    pub(crate) field: &'f Arc<Field>,
    pub(crate) array: &'a dyn Array,
    pub(crate) row: usize,
}

/// The cell that a row of a union names, with the field that `fields` gives for its leg.
pub(crate) fn leg<'f, 'a>(fields: &'f UnionFields, array: &'a dyn Array, row: usize) -> Result<Leg<'f, 'a>> {
    let union = cast::<UnionArray>(array)?;
    let (id, row) = union_row(union, row)?;
    let (_, field) = fields.iter().find(|(leg, _)| *leg == id).ok_or_else(layout)?;
    Ok(Leg { id, field, array: union.child(id).as_ref(), row })
}

fn width(width: i32) -> Result<usize> { usize::try_from(width).map_err(|_| layout()) }

fn cast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout) }

fn layout() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }
