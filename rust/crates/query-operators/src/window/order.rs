use std::{mem::size_of, sync::Arc};

use arrow_schema::{DataType, Field, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, EXTENSION_NAME_KEY};
use rtdb_plan::{WindowInputOrder, WindowKeyLayout};
use rtdb_value::logical::{LogicalType, TimeUnit};
use super::window_step::{LogicalKey, PhysicalKey, admits_layout};

pub struct InputOrder {
    keys: Vec<(usize, WindowKeyLayout)>,
    _reservation: Arc<MemoryReservation>,
}

impl InputOrder {
    /// Materializes a planner-decided [`WindowInputOrder`] under `memory`.
    pub fn from_plan(plan: &WindowInputOrder, memory: &Arc<MemoryBudget>) -> Option<Self> {
        let bytes = super::window_step::order_storage(plan.keys.len(), size_of::<(usize, WindowKeyLayout)>())?;
        let reservation = memory.try_reserve(bytes)?;
        Some(Self {
            keys: plan.keys.clone(),
            _reservation: reservation,
        })
    }

    pub(super) fn admits(&self, batch: &ColumnBatch) -> bool {
        self.keys
            .iter()
            .all(|&(position, key)| batch.columns.get(position).is_some_and(|column| match column {
                Column::Arrow {
                    array,
                    field,
                    logical,
                } => admits_field(key, array.data_type(), field, logical.as_ref()),
                Column::Selected(selected) => {
                    selected.source_layouts().all(|(array, field, logical)| {
                        admits_field(key, array.data_type(), field, logical)
                    })
                }
            }))
    }
}

fn admits_field(key: WindowKeyLayout, array: &DataType, field: &Field, logical: Option<&LogicalType>) -> bool {
    let physical = match arrow_layout(field.data_type()) {
        Some(WindowKeyLayout::Null) => PhysicalKey::Null(field.is_nullable()),
        Some(layout) if layout == key => PhysicalKey::Matching,
        _ => PhysicalKey::Different,
    };
    let logical = match logical {
        None => LogicalKey::Absent,
        Some(LogicalType::Nothing) => LogicalKey::Nothing,
        Some(ty) if WindowKeyLayout::bind(ty) == Some(key) => LogicalKey::Matching,
        Some(_) => LogicalKey::Different,
    };
    admits_layout(array == field.data_type(), field.metadata().contains_key(EXTENSION_NAME_KEY), physical, logical)
}

fn arrow_layout(data_type: &DataType) -> Option<WindowKeyLayout> {
    use WindowKeyLayout as K;
    Some(match data_type {
        DataType::Null => K::Null,
        DataType::Int8 => K::I8,
        DataType::Int16 => K::I16,
        DataType::Int32 => K::I32,
        DataType::Int64 => K::I64,
        DataType::Float32 => K::F32,
        DataType::Float64 => K::F64,
        DataType::Boolean => K::Bool,
        DataType::Utf8 => K::Utf8,
        DataType::Timestamp(physical, timezone) => K::Timestamp(match physical {
            ArrowTimeUnit::Second => TimeUnit::Second,
            ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
            ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
            ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
        }, timezone.is_some()),
        _ => return None,
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn timestamp_order_requires_the_same_tick_and_zone_presence_in_every_source() {
    let ty = DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()));
    let field = Field::new("ts", ty.clone(), false);
    let key = WindowKeyLayout::Timestamp(TimeUnit::Microsecond, true);
    assert!(admits_field(key, &ty, &field, None));
    assert!(!admits_field(key, &DataType::Int64, &field, None));
    assert!(!admits_field(WindowKeyLayout::Timestamp(TimeUnit::Microsecond, false), &ty, &field, None));
    assert!(!admits_field(WindowKeyLayout::Timestamp(TimeUnit::Nanosecond, true), &ty, &field, None));
    assert!(!admits_field(key, &ty, &field, Some(&LogicalType::Null)));
    let nulls = Field::new("ts", DataType::Null, true);
    assert!(admits_field(key, &DataType::Null, &nulls, Some(&LogicalType::Null)));
    assert!(!admits_field(key, &DataType::Null, &nulls, Some(&LogicalType::Nothing)));
}
