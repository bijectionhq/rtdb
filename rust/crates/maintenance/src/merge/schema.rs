use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{FundedBatch, from_field};
use rtdb_format::{batch::{compacted_event_schema, copy_compaction_batch}, event::{EncodedEvent, EventPositionLayout}};
use rtdb_value::{calendar::CivilDate, error::Result, logical::{LogicalType, RunEndWidth, ScalarType}, ordered::StructFields};

use crate::CompactionJob;
use super::input_io::InputSegment;

#[path = "schema_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_step;
use schema_step::{self as step, FieldKind};

#[derive(Clone)]
pub(super) struct OutputSchema {
    pub(super) put: Option<Arc<StructFields<LogicalType>>>,
    pub(super) iid_encoding: Option<RunEndWidth>,
    pub(super) recency: bool,
    pub(super) include_origins: bool,
    pub(super) include_admissions: bool,
    pub(super) include_units: bool,
    pub(super) include_retry_horizons: bool,
    pub(super) positions: EventPositionLayout,
    pub(super) redacted_leg: bool,
}

impl OutputSchema {
    pub(super) fn with_unit_redaction(mut self, job: &CompactionJob) -> Self {
        let masks_closed_units = job.mask.as_ref().is_some_and(|mask| {
            rtdb_fold_persisted::erasure::unit_mask_columns(mask, &job.table).iter().any(|&column| {
                self.put.as_ref().is_some_and(|fields| fields.contains_key(column))
            })
        });
        self.redacted_leg |= masks_closed_units;
        self.include_origins |= self.positions == EventPositionLayout::Mixed
            || (masks_closed_units && self.positions == EventPositionLayout::Unpositioned);
        self
    }

    pub(super) fn with_recency_layout(mut self, partition: Option<CivilDate>) -> Self {
        (self.recency, self.iid_encoding) = step::recency_layout(partition, RunEndWidth::I32);
        self
    }

    pub(super) fn supports_retention(&self) -> bool {
        // The spill codec can rewrite nested union slots before the final writer reads them.
        step::retains_put(self.put.as_ref().map(|fields| {
            fields.iter().all(|(_, ty)| step::retainable(field_kind(ty)))
        }))
    }

    pub(super) fn batch<E: EncodedEvent>(&self, events: &[E], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
        let batch = copy_compaction_batch(events, self.put.as_deref().cloned(), self.iid_encoding, self.recency,
            self.redacted_leg, Some(self.positions), memory)?;
        let batch = if step::pad_column(self.include_origins, batch.as_record_batch().column_by_name(rtdb_format::event::EVENT_ORIGIN_FIELD).is_some()) {
            rtdb_format::batch::append_origins(&batch, std::iter::repeat_n(None, events.len()), memory)?
        } else {
            batch
        };
        let batch = if step::pad_column(self.include_admissions, batch.as_record_batch().column_by_name(rtdb_format::event::WRITE_ADMISSION_FIELD).is_some()) {
            rtdb_format::batch::append_empty_write_admissions(&batch, memory)?
        } else {
            batch
        };
        let batch = if step::pad_column(self.include_units, batch.as_record_batch().column_by_name(rtdb_format::event::DELETE_UNITS_FIELD).is_some()) {
            rtdb_format::batch::append_empty_delete_units(&batch, memory)?
        } else {
            batch
        };
        if step::pad_column(self.include_retry_horizons, batch.as_record_batch().column_by_name(rtdb_format::event::RETRY_HORIZON_FIELD).is_some()) {
            return rtdb_format::batch::append_empty_retry_horizons(&batch, memory);
        }
        Ok(batch)
    }
    pub(super) fn schema(&self) -> Result<SchemaRef> {
        let schema = compacted_event_schema(self.put.as_deref().cloned(), self.iid_encoding, self.recency, self.redacted_leg)?;
        let mut fields = schema.fields().to_vec();
        if self.include_origins { fields.push(Arc::new(rtdb_format::event::event_origin_field())); }
        if let Some(position) = self.positions.field() { fields.push(Arc::new(position)); }
        if self.include_admissions { fields.push(Arc::new(rtdb_format::event::write_admission_field())); }
        if self.include_units { fields.push(Arc::new(rtdb_format::event::delete_units_field())); }
        if self.include_retry_horizons { fields.push(Arc::new(rtdb_format::event::retry_horizon_field())); }
        Ok(Arc::new(arrow_schema::Schema::new(fields)))
    }
}

fn field_kind(ty: &LogicalType) -> FieldKind {
    let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), _ => ty };
    match ty {
        LogicalType::Scalar(ScalarType::FixedSizeBinary(width)) => FieldKind::Fixed(*width),
        LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16
            | ScalarType::I32 | ScalarType::I64 | ScalarType::U8 | ScalarType::U16
            | ScalarType::U32 | ScalarType::U64 | ScalarType::F32 | ScalarType::F64
            | ScalarType::Utf8 | ScalarType::Binary | ScalarType::DateDay | ScalarType::DateMilli
            | ScalarType::Time { .. } | ScalarType::Timestamp { .. } | ScalarType::Duration(_)
            | ScalarType::Uuid) => FieldKind::Supported,
        _ => FieldKind::Unsupported,
    }
}

fn put_type(input: &InputSegment) -> Result<Option<LogicalType>> {
    let schema = input.data.reader.schema();
    let op = schema.field_with_name("op").map_err(crate::invalid)?;
    let DataType::Union(fields, _) = op.data_type() else { return Err(crate::invalid("Input event schema lacks operation union")); };
    let put = fields.iter().find(|(_, field)| {
        let width = match field.data_type() {
            DataType::Struct(fields) => Some(fields.len()),
            _ => None,
        };
        step::include_leg(field.name() == "put", width)
    });
    put.map(|(_, field)| from_field(field)).transpose()
}

pub(super) fn merged_put_schema(inputs: &[InputSegment]) -> Result<Option<StructFields<LogicalType>>> {
    let mut puts = Vec::new();
    for input in inputs {
        if let Some(put) = put_type(input)? { puts.push(put); }
    }
    if !step::needs_join(puts.len()) { return Ok(None); }
    let LogicalType::Struct(fields) = LogicalType::join_all(&puts) else { return Err(crate::invalid("Merged put schema is not a struct")); };
    Ok(Some(fields))
}
