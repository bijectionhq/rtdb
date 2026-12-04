use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::Field;
use rtdb_columnar::{ArrowCell, MemoryBudget, MemoryReservation};
use rtdb_query_columnar::RelayoutInput;
use rtdb_types::{LogicalType, Result};

use super::Column;

fn read_position(column: &Column, row: usize) -> Option<Option<(ArrowCell<'_>, LogicalType)>> {
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
        return Some(None);
    };
    Some(Some(ArrowCell { array, field, row }.logical_position(logical).ok()?))
}

impl Column {
    pub(crate) fn relayout_floats(&self, len: usize, field: &Field, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        let read = |row| read_position(self, row);
        let input = match self {
            Self::Values(values) => RelayoutInput::Values(values),
            _ => RelayoutInput::Arrow(read),
        };
        rtdb_query_columnar::relayout(input, len, field, memory)
    }
}
