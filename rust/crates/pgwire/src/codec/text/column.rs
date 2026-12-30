#[path = "column_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_step;
#[path = "column_w47_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_w47_step;

use column_step as step;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, NullArray,
    builder::{ArrayBuilder, BooleanBuilder, PrimitiveBuilder, StringBuilder},
    types::{ArrowPrimitiveType, DurationMicrosecondType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Time64NanosecondType},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};
use super::super::PgType;
use step::{ArrayKind, Layout, Scalar};

use super::{float, float32, invalid, parse_boolean, visit_array};

/// Decodes a PostgreSQL column using a fixed Arrow layout when supported.
/// The caller admits input, output and scratch allocations.
/// An absent array selects the general text decoder.
pub fn read_text_column<'a>(oid: u32, count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>) -> Result<Option<ArrayRef>> {
    let ty = i32::try_from(oid).ok().and_then(PgType::from_oid);
    let result: ArrayRef = match column_w47_step::layout(ty) {
        Layout::Boolean => {
            let mut builder = BooleanBuilder::with_capacity(count);
            for row in 0..count { builder.append_option(cell(row)?.map(parse_boolean).transpose()?); }
            Arc::new(builder.finish())
        }
        Layout::Scalar(kind) => scalar_column(kind, count, cell)?,
        Layout::Array(kind) => array_column(kind, count, cell)?,
        Layout::Other => {
            if !column_w47_step::can_copy_text(ty) { return Ok(None); }
            string_column(count, cell)?
        }
    };
    Ok(Some(result))
}

fn scalar_column<'a>(
    kind: Scalar, count: usize, cell: impl FnMut(usize) -> Result<Option<&'a str>>,
) -> Result<ArrayRef> {
    match kind {
        Scalar::Small => primitive::<Int16Type>(count, cell, |text| text.parse().map_err(invalid)),
        Scalar::Integer => primitive::<Int32Type>(count, cell, |text| text.parse().map_err(invalid)),
        Scalar::Big => primitive::<Int64Type>(count, cell, |text| text.parse().map_err(invalid)),
        Scalar::Real => primitive::<Float32Type>(count, cell, float32),
        Scalar::Double => primitive::<Float64Type>(count, cell, float),
        Scalar::Time => primitive::<Time64NanosecondType>(count, cell, |text| Ok(rtdb_storage_encoding::calendar::parse_iso_local_time(text)? as i64)),
        Scalar::Duration => primitive::<DurationMicrosecondType>(count, cell, |text| {
            rtdb_storage_encoding::temporal_text::iso_interval::duration_micros(text).map_err(super::super::errors::iso_refused)
        }),
    }
}

fn array_column<'a>(
    kind: ArrayKind, count: usize, cell: impl FnMut(usize) -> Result<Option<&'a str>>,
) -> Result<ArrayRef> {
    match kind {
        ArrayKind::Integer => list(count, cell, false, PrimitiveBuilder::<Int32Type>::new(), append_integer_row::<Int32Type>),
        ArrayKind::Big => list(count, cell, false, PrimitiveBuilder::<Int64Type>::new(), append_integer_row::<Int64Type>),
        ArrayKind::Text => list(count, cell, false, StringBuilder::new(), |builder, text| {
            visit_array(text, |item| { builder.append_option(item.as_deref()); Ok(()) })
        }),
        ArrayKind::Real => float_array::<Float32Type>(count, cell, float32),
        ArrayKind::Double => float_array::<Float64Type>(count, cell, float),
    }
}

fn string_column<'a>(count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>) -> Result<ArrayRef> {
    let mut strings = StringBuilder::with_capacity(count, 0);
    for row in 0..count { strings.append_option(cell(row)?); }
    Ok(Arc::new(strings.finish()))
}

fn float_array<'a, T: ArrowPrimitiveType>(
    count: usize, cell: impl FnMut(usize) -> Result<Option<&'a str>>, parse: impl Fn(&str) -> Result<T::Native>,
) -> Result<ArrayRef> {
    list(count, cell, true, PrimitiveBuilder::<T>::with_capacity(0), |builder, text| {
        visit_array(text, |item| {
            builder.append_option(item.as_deref().map(&parse).transpose()?);
            Ok(())
        })
    })
}

fn primitive<'a, T: ArrowPrimitiveType>(
    count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>, mut parse: impl FnMut(&str) -> Result<T::Native>,
) -> Result<ArrayRef> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(count);
    for row in 0..count { builder.append_option(cell(row)?.map(&mut parse).transpose()?); }
    Ok(Arc::new(builder.finish()))
}

fn append_integer_row<T: ArrowPrimitiveType>(builder: &mut PrimitiveBuilder<T>, text: &str) -> Result<()>
where
    T::Native: std::str::FromStr,
    <T::Native as std::str::FromStr>::Err: std::fmt::Display,
{
    visit_array(text, |item| {
        if let Some(item) = item {
            let value = item.parse().map_err(invalid)?;
            builder.append_value(value);
        } else {
            builder.append_null();
        }
        Ok(())
    })?;
    Ok(())
}

fn list<'a, B: ArrayBuilder>(
    count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>,
    keep_child_type: bool,
    mut builder: B, mut append_row: impl FnMut(&mut B, &'a str) -> Result<()>,
) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(count + 1);
    let mut present = Vec::with_capacity(count);
    offsets.push(0);
    for row in 0..count {
        let text = cell(row)?;
        present.push(text.is_some());
        if let Some(text) = text { append_row(&mut builder, text)?; }
        offsets.push(i32::try_from(builder.len()).map_err(invalid)?);
    }
    let child = builder.finish();
    let (field, child) = if step::null_child(keep_child_type, child.null_count(), child.len()) {
        let field = Field::new("$data$", DataType::Null, step::child_nullable(child.len()));
        (field, Arc::new(NullArray::new(child.len())) as ArrayRef)
    } else {
        (Field::new("$data$", child.data_type().clone(), step::child_nullable(child.null_count())), child)
    };
    let validity = step::needs_validity(&present).then(|| NullBuffer::from(present));
    let list = ListArray::try_new(Arc::new(field), OffsetBuffer::new(offsets.into()), child, validity).map_err(invalid)?;
    Ok(Arc::new(list))
}

pub fn tstzrange_field(name: &str, has_null: bool) -> Result<Field> {
    let logical = PgType::TsTzRange.logical_type().ok_or_else(|| invalid("A timestamp range has no layout"))?;
    rtdb_columnar::to_field(name, &nullable(logical, has_null))
}

fn nullable(logical: LogicalType, has_null: bool) -> LogicalType {
    if has_null { logical.maybe() } else { logical }
}

#[test]
fn text_columns_distinguish_strings_from_general_decoding() {
    for oid in [1043, u32::MAX] {
        let column = read_text_column(oid, 1, |_| Ok(Some("value"))).unwrap().unwrap();
        assert_eq!(column.data_type(), &DataType::Utf8);
    }
    let numeric = read_text_column(1700, 1, |_| panic!("the general decoder owns this cell")).unwrap();
    assert!(numeric.is_none());
}

#[test]
fn integer_lists_preserve_the_width_of_their_elements() {
    for (oid, expected) in [(1007, DataType::Int32), (1016, DataType::Int64)] {
        let column = read_text_column(oid, 1, |_| Ok(Some("{1,2}"))).unwrap().unwrap();
        let list = column.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.values().data_type(), &expected);
    }
}
