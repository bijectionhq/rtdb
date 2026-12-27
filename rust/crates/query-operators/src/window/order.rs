use std::{mem::size_of, sync::Arc};

use arrow_schema::{DataType, Field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, EXTENSION_NAME_KEY};
use rtdb_plan::{WindowInputOrder, WindowKeyLayout};
use rtdb_value::logical::LogicalType;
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
    layout_step::arrow_step(rtdb_value::column_type::ColumnKind::of(data_type)?)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step {
    use rtdb_plan::WindowKeyLayout as K;
    use rtdb_value::{column_type::{ColumnKind as C, TimeUnit as Unit}, logical::TimeUnit};
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match kind {
            C::Null => Some(K::Null),
            C::Boolean => Some(K::Bool),
            C::Int8 => Some(K::I8),
            C::Int16 => Some(K::I16),
            C::Int32 => Some(K::I32),
            C::Int64 => Some(K::I64),
            C::Float32 => Some(K::F32),
            C::Float64 => Some(K::F64),
            C::Utf8 => Some(K::Utf8),
            C::Timestamp { unit, zoned } => Some(K::Timestamp(match unit {
                Unit::Second => TimeUnit::Second,
                Unit::Millisecond => TimeUnit::Millisecond,
                Unit::Microsecond => TimeUnit::Microsecond,
                Unit::Nanosecond => TimeUnit::Nanosecond,
            }, zoned)),
            _ => None,
        },
    ))]
    pub(super) fn arrow_step(kind: C) -> Option<K> {
        Some(match kind {
            C::Null => K::Null,
            C::Int8 => K::I8,
            C::Int16 => K::I16,
            C::Int32 => K::I32,
            C::Int64 => K::I64,
            C::Float32 => K::F32,
            C::Float64 => K::F64,
            C::Boolean => K::Bool,
            C::Utf8 => K::Utf8,
            C::Timestamp { unit, zoned } => K::Timestamp(match unit {
                Unit::Second => TimeUnit::Second,
                Unit::Millisecond => TimeUnit::Millisecond,
                Unit::Microsecond => TimeUnit::Microsecond,
                Unit::Nanosecond => TimeUnit::Nanosecond,
            }, zoned),
            _ => return None,
        })
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn timestamp_order_requires_the_same_tick_and_zone_presence_in_every_source() {
    use arrow_schema::TimeUnit as ArrowTimeUnit;
    use rtdb_value::logical::TimeUnit;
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
