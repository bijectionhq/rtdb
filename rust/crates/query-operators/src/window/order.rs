use std::{mem::size_of, sync::Arc};

use arrow_schema::{DataType, Field, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, EXTENSION_NAME_KEY};
use rtdb_plan::{WindowInputOrder, WindowKeyLayout};
use rtdb_value::{
    logical::{LogicalType, TimeUnit},
    value::Value,
};

pub struct InputOrder {
    keys: Vec<(usize, WindowKeyLayout)>,
    _reservation: Arc<MemoryReservation>,
}

impl InputOrder {
    /// Materializes a planner-decided [`WindowInputOrder`] under `memory`.
    pub fn from_plan(plan: &WindowInputOrder, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let width = plan.keys.len();
        if width == 0 {
            return None;
        }
        let bytes = width
            .checked_mul(size_of::<(usize, WindowKeyLayout)>())?
            .checked_add(256)?;
        let reservation = memory.try_reserve(bytes)?;
        Some(Self {
            keys: plan.keys.clone(),
            _reservation: reservation,
        })
    }

    pub(super) fn admits(&self, batch: &ColumnBatch) -> bool {
        self.keys
            .iter()
            .all(|&(position, key)| match &batch.columns[position] {
                Column::Arrow {
                    array,
                    field,
                    logical,
                } => {
                    array.data_type() == field.data_type()
                        && admits_field(key, field, logical.as_ref())
                }
                Column::Selected(selected) => {
                    selected.source_layouts().all(|(array, field, logical)| {
                        array.data_type() == field.data_type()
                            && admits_field(key, field, logical)
                    })
                }
                Column::Values(values) => values.iter().all(|value| admits_value(key, value)),
            })
    }
}

fn admits_field(key: WindowKeyLayout, field: &Field, logical: Option<&LogicalType>) -> bool {
    if field.metadata().contains_key(EXTENSION_NAME_KEY) {
        return false;
    }
    if field.data_type() == &DataType::Null {
        return field.is_nullable() && logical != Some(&LogicalType::Nothing);
    }
    if logical.is_some_and(|logical| WindowKeyLayout::bind(logical) != Some(key)) {
        return false;
    }
    if let (WindowKeyLayout::Timestamp(unit, zoned), DataType::Timestamp(physical, timezone)) = (key, field.data_type()) {
        let physical = match physical {
            ArrowTimeUnit::Second => TimeUnit::Second,
            ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
            ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
            ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
        };
        return unit == physical && zoned == timezone.is_some();
    }
    matches!(
        (key, field.data_type()),
        (WindowKeyLayout::I8, DataType::Int8)
            | (WindowKeyLayout::I16, DataType::Int16)
            | (WindowKeyLayout::I32, DataType::Int32)
            | (WindowKeyLayout::I64, DataType::Int64)
            | (WindowKeyLayout::F32, DataType::Float32)
            | (WindowKeyLayout::F64, DataType::Float64)
            | (WindowKeyLayout::Bool, DataType::Boolean)
            | (WindowKeyLayout::Utf8, DataType::Utf8)
    )
}

fn admits_value(key: WindowKeyLayout, value: &Value) -> bool {
    if let (WindowKeyLayout::Timestamp(unit, zoned), Value::Timestamp { unit: actual, timezone, .. }) = (key, value) {
        return unit == *actual && zoned == timezone.is_some();
    }
    matches!(
        (key, value),
        (_, Value::Null)
            | (WindowKeyLayout::I8, Value::I8(_))
            | (WindowKeyLayout::I16, Value::I16(_))
            | (WindowKeyLayout::I32, Value::I32(_))
            | (WindowKeyLayout::I64, Value::I64(_))
            | (WindowKeyLayout::F32, Value::F32(_))
            | (WindowKeyLayout::F64, Value::F64(_))
            | (WindowKeyLayout::Bool, Value::Bool(_))
            | (WindowKeyLayout::Utf8, Value::Utf8(_))
    )
}
