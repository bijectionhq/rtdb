#[path = "cells_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cells_step;

use arrow_array::Array;
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowUnit};
use rtdb_budget::allocation::AllocationScope;
use crate::{ArrowCell, Cells, Raw};
use {rtdb_value::error::Result, rtdb_storage_encoding::{
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    period_relation::Period,
    value::Value,
}};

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

/// Columnar period and zoned-microsecond timestamp readers used by temporal joins.
pub mod periods {
    use super::*;

    pub fn is_zoned_micros(ty: &LogicalType) -> bool {
        let LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) = nonnull(ty) else {
            return false;
        };
        cells_step::zoned_micros(*unit == TimeUnit::Microsecond, timezone.is_some())
    }

    fn arrow_micros(field: &ArrowField) -> bool {
        let DataType::Timestamp(unit, timezone) = field.data_type() else {
            return false;
        };
        cells_step::zoned_micros(*unit == ArrowUnit::Microsecond, timezone.is_some())
    }

    fn null_field(field: &ArrowField, logical: Option<&LogicalType>) -> bool {
        cells_step::null_cell(
            field.data_type() == &DataType::Null, field.is_nullable(), logical.map(|ty| *ty == LogicalType::Null),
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
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
            return Some(None);
        };
        if !cells_step::timestamp_field(array.data_type() == field.data_type(), field.metadata().is_empty()) {
            return None;
        }
        if null_field(field, logical) {
            return Some(None);
        }
        timestamp_value(array, field, logical, row)
    }

    fn timestamp_value(array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Option<Option<i64>> {
        if !cells_step::timestamp_cell(arrow_micros(field), logical.map(is_zoned_micros)) {
            return None;
        }
        ticks(&Cells::open(array).ok()??, row)
    }

    /// The period in a row, and `None` within for a null. A row that holds none has no answer here, and the general way
    /// reports it.
    pub fn bounds(column: &Column, row: usize) -> Option<Option<Period>> {
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
            return Some(None);
        };
        bounds_arrow(array, field, logical, row)
    }

    pub(crate) fn bounds_arrow(
        array: &dyn Array,
        field: &ArrowField,
        logical: Option<&LogicalType>,
        row: usize,
    ) -> Option<Option<Period>> {
        if !cells_step::period_row(array.data_type() == field.data_type(), row, array.len()) {
            return None;
        }
        if null_field(field, logical) {
            return Some(None);
        }
        if !period_layout(field, logical) { return None; }
        period_value(array, field, row)
    }

    fn period_value(array: &dyn Array, field: &ArrowField, row: usize) -> Option<Option<Period>> {
        if array.is_null(row) {
            return Some(None);
        }
        read_period(array, field, row)
    }

    fn period_layout(field: &ArrowField, logical: Option<&LogicalType>) -> bool {
        let DataType::FixedSizeList(child, width) = field.data_type() else { return false; };
        let extension = field.extension_type_name() == Some(crate::ExtensionType::TimestampTzRange.name());
        cells_step::period_layout(
            cells_step::period_field(*width, extension, logical.map(is_period)),
            cells_step::endpoint_field(child.metadata().is_empty(), arrow_micros(child)),
        )
    }

    fn read_period(array: &dyn Array, field: &ArrowField, row: usize) -> Option<Option<Period>> {
        let (_, children, cells) = ArrowCell { field, array, row }.sequence_range()?;
        let endpoints = Cells::open(children).ok()??;
        let (lower, upper) = (ticks(&endpoints, cells.start)??, ticks(&endpoints, cells_step::last_endpoint(cells.end)?)??);
        Period::new(Some(lower), Some(upper)).map(Some)
    }

    /// The count in a row of a column of timestamps, and `None` within for a null. A row that cannot be read has no answer
    /// here, and the general way reports it.
    fn ticks(cells: &Cells<'_>, row: usize) -> Option<Option<i64>> {
        match cells.get(row).ok()? {
            Some(Raw::Count64(count)) => Some(Some(count)),
            Some(_) => None,
            None => Some(None),
        }
    }
}
