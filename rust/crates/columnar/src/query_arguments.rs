use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, value::Value};

use crate::from_field;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

fn overflow() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-request", "Flight allocation size overflow")
}

fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(overflow)
}

fn mul(value: usize, factor: usize) -> Result<usize> {
    value.checked_mul(factor).ok_or_else(overflow)
}

pub fn schema_bound(schema: &Schema) -> Result<usize> {
    let metadata = schema.metadata().iter().try_fold(8192, |size, (key, value)| add(size, add(mul(add(key.len(), value.len())?, 8)?, 128)?))?;
    schema.fields().iter().try_fold(metadata, |size, field| {
        add(size, add(mul(field.size(), 8)?, 2048)?)
    })
}
fn logical_parameter_types(schema: &Schema) -> Result<Vec<LogicalType>> {
    schema.fields().iter().map(|field| from_field(field)).collect()
}

pub struct ParameterTypes {
    types: Vec<LogicalType>,
    reservation: Arc<MemoryReservation>,
}
impl ParameterTypes {
    pub fn from_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = batch.schema_ref();
        let reservation = memory.reserve(schema_bound(schema)?)?;
        Ok(Self { types: logical_parameter_types(schema)?, reservation })
    }

    pub fn compact(&mut self) -> Result<()> {
        let spare = self.types.capacity() - self.types.len();
        let retained = self.types.iter().try_fold(add(256, mul(spare, std::mem::size_of::<LogicalType>())?)?, |bytes, ty| {
            add(bytes, ty.retained_bytes()?)
        })?;
        let grant = Arc::get_mut(&mut self.reservation).expect("parameter types own their grant");
        if retained <= grant.bytes() {
            grant.shrink_to(retained)
        } else {
            grant.grow_to(retained)
        }
    }

    pub fn as_slice(&self) -> &[LogicalType] { &self.types }
}

pub fn validate_argument_columns(record: &RecordBatch, types: &[LogicalType], memory: &Arc<MemoryBudget>) -> Result<()> {
    for ((field, array), logical) in record.schema_ref().fields().iter().zip(record.columns()).zip(types) {
        crate::validate_readable_column(field, array.as_ref(), logical, memory)?;
    }
    Ok(())
}

pub fn reserve_first_query_row(batch: &RecordBatch, width: usize, memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    if batch.num_rows() == 0 { return Err(Anomaly::incorrect("rtdb/invalid-request", "Query parameter batch has no rows")); }
    let bound = batch.schema_ref().fields().iter().zip(batch.columns()).try_fold(mul(width, std::mem::size_of::<Value>())?, |bytes, (field, array)| {
        add(bytes, crate::estimate_read_value_bytes(field, array.as_ref(), 0)?)
    })?;
    memory.reserve(bound)
}

pub fn first_query_row(batch: &RecordBatch, types: &[LogicalType], memory: &Arc<MemoryBudget>) -> Result<(Vec<Value>, Arc<MemoryReservation>)> {
    let charge = reserve_first_query_row(batch, types.len(), memory)?;
    let mut row = Vec::with_capacity(types.len());
    for ((field, array), ty) in batch.schema_ref().fields().iter().zip(batch.columns()).zip(types) {
        row.push(crate::read_value_as(ty, field, array.as_ref(), 0)?);
    }
    row.iter_mut().try_for_each(Value::admit_object_dates)?;
    Ok((row, charge))
}

