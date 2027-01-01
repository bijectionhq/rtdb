//! Takes Arrow arrays apart into the plain slices that [`crate::page`] judges.
//!
//! These functions pass on what Arrow's accessors give. What does not fit together is refused by the page's check and
//! becomes an error here.

use std::{ops::Range, sync::Arc};

use arrow_array::{Array, ArrowPrimitiveType, FixedSizeBinaryArray, FixedSizeListArray, GenericByteArray, ListArray, MapArray, PrimitiveArray, RunArray, UnionArray, types::{ByteArrayType, Int16Type, Int32Type, Int64Type, RunEndIndexType}};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, NullBuffer};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use rtdb_value::error::{Anomaly, Result};

use crate::page::{Bits, Flaw, Page, Texts, fixed_span, leg_row, long_row_span, row_span};

#[path = "parts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parts_step;

fn refused(flaw: Flaw) -> Anomaly {
    Anomaly::from_code(crate::errors::ARRAY_LAYOUT, match flaw {
        Flaw::ShortBits => "An Arrow bitmap ends before its last bit",
        Flaw::NullCount => "An Arrow array has another count of null bits than of rows",
        Flaw::Offsets => "The offsets of an Arrow array fall or leave its values",
    })
}

pub(crate) fn valid(nulls: Option<&NullBuffer>) -> Result<Option<Bits<'_>>> {
    nulls.map(|nulls| Bits::check(nulls.validity(), nulls.offset(), nulls.len())).transpose().map_err(refused)
}

/// The type that a cell of `logical` has in the leg or the run where it stands.
pub(crate) fn held_type<'a>(
    logical: &'a rtdb_storage_encoding::logical::LogicalType,
    held: &Held<'_, '_>,
) -> Result<std::borrow::Cow<'a, rtdb_storage_encoding::logical::LogicalType>> {
    use rtdb_storage_encoding::logical::LogicalType;
    let (run, leg) = match logical {
        LogicalType::RunEndEncoded { value, .. } => (Some(value.as_ref()), None),
        LogicalType::Union(legs) => (None, leg_named(legs, held.field)),
        _ => (None, None),
    };
    match parts_step::stated_type(run, leg, held.leg.is_some()) {
        Some(named) => Ok(std::borrow::Cow::Borrowed(named)),
        None => crate::schema::from_field(held.field).map(std::borrow::Cow::Owned),
    }
}

fn leg_named<'a>(legs: &'a rtdb_storage_encoding::ordered::OrderedSet<rtdb_storage_encoding::logical::LogicalType>, field: &Field)
    -> Option<&'a rtdb_storage_encoding::logical::LogicalType> {
    legs.iter().find(|leg| crate::schema::leg_name(leg).is_ok_and(|name| name == *field.name()))
}

/// The rows of a column of fixed width.
pub fn page<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>) -> Result<Page<'_, T::Native>> {
    Page::check(array.values(), valid(array.nulls())?).map_err(refused)
}

/// The rows `rows` of a column of texts or binary values. Only the offsets of these rows are judged, and
/// never whether the bytes of a text are UTF-8.
pub fn texts<T: ByteArrayType<Offset = i32>>(array: &GenericByteArray<T>, rows: Range<usize>) -> Result<Texts<'_>> {
    let offsets = array.value_offsets();
    let offsets = parts_step::offsets_of(rows.start, rows.end, offsets.len())
        .and_then(|(start, end)| offsets.get(start..end)).ok_or_else(layout)?;
    let nulls = array.nulls().map(|nulls| Bits::check(nulls.validity(), nulls.offset(), nulls.len())
        .and_then(|bits| bits.slice(rows.start, rows.end).ok_or(Flaw::NullCount))).transpose().map_err(refused)?;
    Texts::check(offsets, array.value_data(), nulls).map_err(refused)
}

/// The bits of a column of truth values, those under its nulls among them.
pub(crate) fn bits(values: &BooleanBuffer) -> Result<Bits<'_>> {
    Bits::check(values.values(), values.offset(), values.len()).map_err(refused)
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
pub(crate) fn id_count(legs: &UnionFields) -> usize { legs.iter().fold(0, |most, (id, _)| parts_step::count_through(most, id)) }

/// What stands at the id of each leg, in the order of the legs.
pub(crate) fn by_leg<T: Default>(legs: &UnionFields, mut by_id: Vec<T>) -> Vec<T> {
    legs.iter().map(|(id, _)| {
        let place = parts_step::place_of(id, by_id.len());
        place.and_then(|place| by_id.get_mut(place)).map(std::mem::take).unwrap_or_default()
    }).collect()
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

/// The values of a run-end encoded column, and which of them hold `rows`.
pub(crate) fn runs(array: &dyn Array, rows: Range<usize>) -> Result<(&dyn Array, Range<usize>)> {
    fn of<'a, R: RunEndIndexType>(array: &'a dyn Array, rows: &Range<usize>) -> Option<(&'a dyn Array, Option<Range<usize>>)> {
        let runs = array.as_any().downcast_ref::<RunArray<R>>()?;
        let (ends, values) = (runs.run_ends(), runs.values().as_ref());
        let held = parts_step::shifted(ends.offset(), rows.start, rows.end).and_then(|(start, end)| crate::runs_of_rows(ends.values(), start, end, |end| end.as_usize()));
        Some((values, held.filter(|held| parts_step::lies_within(held.end, values.len()))))
    }
    if !parts_step::lies_within(rows.end, array.len()) { return Err(layout()); }
    let (values, held) = of::<Int16Type>(array, &rows)
        .or_else(|| of::<Int32Type>(array, &rows))
        .or_else(|| of::<Int64Type>(array, &rows))
        .ok_or_else(layout)?;
    Ok((values, held.ok_or_else(layout)?))
}

/// The cell that a cell of a union or of a run-end encoded column stands for.
pub(crate) struct Held<'f, 'a> {
    pub(crate) field: &'f Arc<Field>,
    pub(crate) array: &'a dyn Array,
    pub(crate) row: usize,
    /// The leg of the union, or none in a run.
    pub(crate) leg: Option<i8>,
}

/// One step into a dense union or a run-end encoded column. `None` where `field` is neither, so the cell is its own.
pub(crate) fn held<'f, 'a>(field: &'f Field, array: &'a dyn Array, row: usize) -> Result<Option<Held<'f, 'a>>> {
    Ok(Some(match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => {
            let leg = leg(fields, array, row)?;
            Held { field: leg.field, array: leg.array, row: leg.row, leg: Some(leg.id) }
        }
        DataType::RunEndEncoded(_, field) => {
            let (array, runs) = runs(array, row..parts_step::end_of_row(row).ok_or_else(layout)?)?;
            Held { field, array, row: runs.start, leg: None }
        }
        _ => return Ok(None),
    }))
}

fn width(width: i32) -> Result<usize> { parts_step::width_of(width).ok_or_else(layout) }

pub(crate) fn cast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout) }

pub(crate) fn layout() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }
