use arrow_array::Array;
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowUnit};
use rtdb_budget::allocation::AllocationScope;
use crate::{ArrowCell, Cells, Raw};
use rtdb_value::{
    error::Result,
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    period_relation::Period,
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
        let endpoints = Cells::open(children).ok()??;
        let (lower, upper) = (ticks(&endpoints, cells.start)??, ticks(&endpoints, cells.end.checked_sub(1)?)??);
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
