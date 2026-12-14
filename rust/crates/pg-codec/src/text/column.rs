use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, NullArray, UnionArray,
    builder::{ArrayBuilder, BooleanBuilder, PrimitiveBuilder, StringBuilder},
    types::{ArrowPrimitiveType, DurationMicrosecondType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Time64NanosecondType},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use rtdb_value::{error::Result, logical::LogicalType};
use crate::PgType;

use super::{float, float32, invalid, parse_boolean, visit_array};

/// Decodes a PostgreSQL column using a fixed Arrow layout when supported.
/// The caller admits input, output and scratch allocations.
/// An absent array selects the general text decoder.
pub fn read_text_column<'a>(oid: u32, count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>) -> Result<Option<ArrayRef>> {
    let result: ArrayRef = match oid {
        16 => {
            let mut builder = BooleanBuilder::with_capacity(count);
            for row in 0..count { builder.append_option(cell(row)?.map(parse_boolean).transpose()?); }
            Arc::new(builder.finish())
        }
        21 => primitive::<Int16Type>(count, cell, |text| text.parse().map_err(invalid))?,
        23 => primitive::<Int32Type>(count, cell, |text| text.parse().map_err(invalid))?,
        20 => primitive::<Int64Type>(count, cell, |text| text.parse().map_err(invalid))?,
        700 => primitive::<Float32Type>(count, cell, float32)?,
        701 => primitive::<Float64Type>(count, cell, float)?,
        1083 => primitive::<Time64NanosecondType>(count, cell, |text| Ok(rtdb_value::calendar::parse_iso_local_time(text)? as i64))?,
        11112 => primitive::<DurationMicrosecondType>(count, cell, crate::interval::duration_micros)?,
        1007 => list(count, cell, false, PrimitiveBuilder::<Int32Type>::new(), append_integer_row::<Int32Type>)?,
        1016 => list(count, cell, false, PrimitiveBuilder::<Int64Type>::new(), append_integer_row::<Int64Type>)?,
        1009 => list(count, cell, false, StringBuilder::new(), |builder, text| {
            visit_array(text, |item| { builder.append_option(item.as_deref()); Ok(()) })
        })?,
        1021 => float_array::<Float32Type>(count, cell, float32)?,
        1022 => float_array::<Float64Type>(count, cell, float)?,
        oid if PgType::from_oid(oid as i32).is_none() || matches!(oid, 25 | 1042 | 1043) => {
            let mut builder = StringBuilder::with_capacity(count, 0);
            for row in 0..count { builder.append_option(cell(row)?); }
            Arc::new(builder.finish())
        }
        _ => return Ok(None),
    };
    Ok(Some(result))
}

fn float_array<'a, T: ArrowPrimitiveType>(
    count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>, parse: impl Fn(&str) -> Result<T::Native>,
) -> Result<ArrayRef> {
    let build = |count, cell: &mut dyn FnMut(usize) -> Result<Option<&'a str>>| {
        list(count, cell, true, PrimitiveBuilder::<T>::with_capacity(0), |builder, text| {
            visit_array(text, |item| {
                builder.append_option(item.as_deref().map(&parse).transpose()?);
                Ok(())
            })
        })
    };
    let mut has_text = false;
    for row in 0..count {
        if cell(row)?.is_some_and(float_array_text_layout) { has_text = true; break; }
    }
    if !has_text { return build(count, &mut cell); }

    let mut lists = Vec::new();
    let mut strings = StringBuilder::with_capacity(count, 0);
    let mut nulls = 0;
    let mut legs = Vec::with_capacity(3);
    let mut ids = Vec::with_capacity(count);
    let mut offsets = Vec::with_capacity(count);
    for row in 0..count {
        let (name, offset) = match cell(row)? {
            Some(text) if float_array_text_layout(text) => {
                let offset = strings.len();
                strings.append_value(text);
                ("utf8", offset)
            }
            Some(text) => {
                let offset = lists.len();
                lists.push(text);
                ("list", offset)
            }
            None => {
                let offset = nulls;
                nulls += 1;
                ("null", offset)
            }
        };
        let leg = legs.iter().position(|&candidate| candidate == name).unwrap_or(legs.len());
        if leg == legs.len() { legs.push(name); }
        ids.push(leg as i8);
        offsets.push(i32::try_from(offset).map_err(invalid)?);
    }
    if lists.is_empty() {
        let mut strings = StringBuilder::with_capacity(count, 0);
        for row in 0..count { strings.append_option(cell(row)?); }
        return Ok(Arc::new(strings.finish()));
    }
    let lists = build(lists.len(), &mut |row| Ok(Some(lists[row])))?;
    let strings = Arc::new(strings.finish());
    let children: Vec<ArrayRef> = legs.iter().map(|name| match *name {
        "list" => lists.clone(),
        "utf8" => strings.clone(),
        _ => Arc::new(NullArray::new(nulls)),
    }).collect();
    let fields = legs.iter().zip(&children).map(|(&name, child)| Field::new(name, child.data_type().clone(), name == "null"));
    let fields = UnionFields::try_new(0..legs.len() as i8, fields).map_err(invalid)?;
    Ok(Arc::new(UnionArray::try_new(fields, ids.into(), Some(offsets.into()), children).map_err(invalid)?))
}

pub(super) fn float_array_text_layout(text: &str) -> bool {
    let text = text.trim_start();
    text.starts_with('[') || text.strip_prefix('{').is_some_and(|inner| inner.trim_start().starts_with('{'))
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
    let (field, child) = if !keep_child_type && child.null_count() == child.len() {
        let field = Field::new("$data$", DataType::Null, !child.is_empty());
        (field, Arc::new(NullArray::new(child.len())) as ArrayRef)
    } else {
        (Field::new("$data$", child.data_type().clone(), child.null_count() != 0), child)
    };
    let validity = present.iter().any(|&valid| !valid).then(|| NullBuffer::from(present));
    let list = ListArray::try_new(Arc::new(field), OffsetBuffer::new(offsets.into()), child, validity).map_err(invalid)?;
    Ok(Arc::new(list))
}

fn source_field(name: &str, array: &ArrayRef) -> Field {
    Field::new(name, array.data_type().clone(), !array.is_empty()
        && (array.null_count() != 0 || array.data_type() == &DataType::Null))
}

pub(super) fn vector_width(typmod: i32) -> Result<usize> {
    usize::try_from(typmod).ok().filter(|width| *width > 0)
        .ok_or_else(|| invalid("Invalid pgvector dimension"))
}

fn vector_component(text: &str) -> Result<f32> {
    let value = float32(text.trim())?;
    if !value.is_finite() { return Err(invalid("pgvector components must be finite")); }
    Ok(value)
}

pub fn tstzrange_field(name: &str, has_null: bool) -> Result<Field> {
    let logical = PgType::TsTzRange.logical_type().expect("range type");
    rtdb_columnar::to_field(name, &nullable(logical, has_null))
}

fn nullable(logical: LogicalType, has_null: bool) -> LogicalType {
    if has_null { logical.maybe() } else { logical }
}
