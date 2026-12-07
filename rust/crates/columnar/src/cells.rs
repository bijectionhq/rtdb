use std::collections::HashMap;

use arrow_array::{Array, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowUnit};
use rtdb_budget::allocation::AllocationScope;
use crate::{ArrowCell, TextCell, from_field, text_cell};
use rtdb_value::{
    error::Result,
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    value::Value,
};

use crate::{Column, nonnull};

/// Reads one execution value from `column` at `row`, charging its allocation bound to `allocation` if provided.
pub fn expression_value(
    column: &Column,
    row: usize,
    admit_dates: bool,
    allocation: Option<&AllocationScope>,
) -> Result<Value> {
    if let Some(scope) = allocation {
        scope.reserve(column.bound(row)?)?;
    }
    column.execution_value(row, admit_dates)
}

/// Caches inferred `LogicalType`s per Arrow `Field` pointer when scanning text cells across a batch.
#[derive(Default)]
pub struct TextTypes<'a>(HashMap<usize, (&'a ArrowField, LogicalType)>);

impl<'a> TextTypes<'a> {
    fn infer(&mut self, field: &'a ArrowField) -> Result<&LogicalType> {
        use std::collections::hash_map::Entry;
        let entry = match self.0.entry(std::ptr::from_ref(field) as usize) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert((field, from_field(field)?)),
        };
        Ok(&entry.1)
    }

    pub fn text(&mut self, column: &'a Column, row: usize) -> Result<TextCell<'a>> {
        match column {
            Column::Values(values) => match values.get(row) {
                None | Some(Value::Null | Value::Undefined) => Ok(TextCell::Missing),
                Some(Value::Utf8(text)) => Ok(TextCell::Utf8(text)),
                Some(_) => Ok(TextCell::Other),
            },
            _ => match column.arrow_cell(row).flatten() {
                None => Ok(TextCell::Missing),
                Some((array, field, logical, index)) => {
                    let logical = match logical {
                        Some(logical) => logical,
                        None => self.infer(field)?,
                    };
                    text_cell(logical, field, array, index)
                }
            },
        }
    }
}

/// Columnar period and zoned-microsecond timestamp readers used by temporal joins.
pub mod periods {
    use super::*;

    pub fn is_zoned_micros(ty: &LogicalType) -> bool {
        matches!(
            nonnull(ty),
            LogicalType::Scalar(ScalarType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some(_),
            })
        )
    }

    pub fn is_period(ty: &LogicalType) -> bool {
        matches!(
            nonnull(ty),
            LogicalType::List {
                kind: ListKind::TimestampTzRange,
                element,
            } if is_zoned_micros(element)
        )
    }

    pub fn timestamp_ticks(column: &Column, row: usize) -> Option<Option<i64>> {
        if let Column::Values(values) = column {
            return match values.get(row)? {
                Value::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: Some(_),
                    value,
                } => Some(Some(*value)),
                Value::Null | Value::Undefined => Some(None),
                _ => None,
            };
        }
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
            return Some(None);
        };
        if array.data_type() != field.data_type() || !field.metadata().is_empty() {
            return None;
        }
        if field.data_type() == &DataType::Null
            && field.is_nullable()
            && logical.is_none_or(|ty| *ty == LogicalType::Null)
        {
            return Some(None);
        }
        if !matches!(
            field.data_type(),
            DataType::Timestamp(ArrowUnit::Microsecond, Some(_))
        ) || logical.is_some_and(|ty| !is_zoned_micros(ty))
        {
            return None;
        }
        let values = array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
        Some(values.is_valid(row).then(|| values.value(row)))
    }

    pub fn bounds(column: &Column, row: usize) -> Option<Option<(i64, i64)>> {
        if let Column::Values(values) = column {
            return match values.get(row)? {
                Value::TimestampTzRange { lower, upper } => Some(Some((*lower, *upper))),
                Value::Null | Value::Undefined => Some(None),
                _ => None,
            };
        }
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
            return Some(None);
        };
        bounds_arrow(array, field, logical, row)
    }

    fn bounds_arrow(
        array: &dyn Array,
        field: &ArrowField,
        logical: Option<&LogicalType>,
        row: usize,
    ) -> Option<Option<(i64, i64)>> {
        if array.data_type() != field.data_type() || row >= array.len() {
            return None;
        }
        if field.data_type() == &DataType::Null
            && field.is_nullable()
            && logical.is_none_or(|ty| *ty == LogicalType::Null)
        {
            return Some(None);
        }
        let DataType::FixedSizeList(child, 2) = field.data_type() else {
            return None;
        };
        if field.extension_type_name() != Some(crate::ExtensionType::TimestampTzRange.name())
            || logical.is_some_and(|ty| !is_period(ty))
            || !child.metadata().is_empty()
            || !matches!(
                child.data_type(),
                DataType::Timestamp(ArrowUnit::Microsecond, Some(_))
            )
        {
            return None;
        }
        if array.is_null(row) {
            return Some(None);
        }
        let (_, children, cells) = ArrowCell { field, array, row }.sequence_range()?;
        let endpoints = children.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
        let (lower, upper) = (cells.start, cells.end - 1);
        if endpoints.is_null(lower) || endpoints.is_null(upper) {
            return None;
        }
        Some(Some((endpoints.value(lower), endpoints.value(upper))))
    }
}
