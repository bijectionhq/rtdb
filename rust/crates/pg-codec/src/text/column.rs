#[path = "column_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_step;
use column_step as step;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ListArray, NullArray, UnionArray,
    builder::{ArrayBuilder, BooleanBuilder, PrimitiveBuilder, StringBuilder},
    types::{ArrowPrimitiveType, DurationMicrosecondType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Time64NanosecondType},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, UnionFields};
use rtdb_value::{error::Result, logical::LogicalType};
use crate::PgType;
use step::{ArrayKind, Layout, Scalar};

use super::{float, float32, invalid, parse_boolean, visit_array};

/// Decodes a PostgreSQL column using a fixed Arrow layout when supported.
/// The caller admits input, output and scratch allocations.
/// An absent array selects the general text decoder.
pub fn read_text_column<'a>(oid: u32, count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>) -> Result<Option<ArrayRef>> {
    let result: ArrayRef = match step::layout(oid) {
        Layout::Boolean => {
            let mut builder = BooleanBuilder::with_capacity(count);
            for row in 0..count { builder.append_option(cell(row)?.map(parse_boolean).transpose()?); }
            Arc::new(builder.finish())
        }
        Layout::Scalar(kind) => scalar_column(kind, count, cell)?,
        Layout::Array(kind) => array_column(kind, count, cell)?,
        Layout::Other => {
            if !step::use_text(oid, PgType::from_oid(oid as i32).is_some()) { return Ok(None); }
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
        Scalar::Time => primitive::<Time64NanosecondType>(count, cell, |text| Ok(rtdb_value::calendar::parse_iso_local_time(text)? as i64)),
        Scalar::Duration => primitive::<DurationMicrosecondType>(count, cell, |text| {
            rtdb_value::temporal_text::iso_interval::duration_micros(text).map_err(crate::errors::iso_refused)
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

struct FloatRows<'a> {
    lists: Vec<&'a str>,
    strings: StringBuilder,
    nulls: usize,
    legs: Vec<&'static str>,
    ids: Vec<i8>,
    offsets: Vec<i32>,
}

impl<'a> FloatRows<'a> {
    fn append(&mut self, value: Option<&'a str>) -> Result<()> {
        let (name, offset) = match value {
            Some(text) if float_array_text_layout(text) => {
                let offset = self.strings.len();
                self.strings.append_value(text);
                ("utf8", offset)
            }
            Some(text) => {
                let offset = self.lists.len();
                self.lists.push(text);
                ("list", offset)
            }
            None => {
                let offset = self.nulls;
                self.nulls += 1;
                ("null", offset)
            }
        };
        let held = self.legs.iter().position(|&candidate| candidate == name);
        let (leg, fresh) = step::leg_slot(held, self.legs.len());
        if fresh { self.legs.push(name); }
        self.ids.push(leg as i8);
        self.offsets.push(i32::try_from(offset).map_err(invalid)?);
        Ok(())
    }

    fn finish(self, lists: ArrayRef) -> Result<ArrayRef> {
        let Self { mut strings, nulls, legs, ids, offsets, .. } = self;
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
}

fn string_column<'a>(count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>) -> Result<ArrayRef> {
    let mut strings = StringBuilder::with_capacity(count, 0);
    for row in 0..count { strings.append_option(cell(row)?); }
    Ok(Arc::new(strings.finish()))
}

fn has_text_row<'a>(count: usize, mut cell: impl FnMut(usize) -> Result<Option<&'a str>>) -> Result<bool> {
    for row in 0..count {
        if cell(row)?.is_some_and(float_array_text_layout) { return Ok(true); }
    }
    Ok(false)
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
    if !has_text_row(count, &mut cell)? { return build(count, &mut cell); }

    let mut rows = FloatRows {
        strings: StringBuilder::with_capacity(count, 0),
        legs: Vec::with_capacity(3),
        ids: Vec::with_capacity(count),
        offsets: Vec::with_capacity(count),
        lists: Vec::new(),
        nulls: 0,
    };
    for row in 0..count { rows.append(cell(row)?)?; }
    if step::text_only(rows.lists.len()) { return string_column(count, cell); }
    let lists = build(rows.lists.len(), &mut |row| rows.lists.get(row).copied().map(Some).ok_or_else(|| invalid("A float array column has a missing row")))?;
    rows.finish(lists)
}

pub(super) fn float_array_text_layout(text: &str) -> bool {
    let text = text.trim_start();
    step::text_array(text.starts_with('['), text.strip_prefix('{').is_some_and(|inner| inner.trim_start().starts_with('{')))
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
