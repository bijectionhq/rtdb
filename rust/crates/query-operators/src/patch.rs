use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, gather_nullable_column_iter, times};
use rtdb_plan::{ColumnId, PatchEndpoint, Schema};
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
    instant_text::Instant,
    timestamp::Timestamp,
    value::Value,
};

use crate::{expression_execution::ExpressionExecution, invalid};

pub struct BatchPatchGaps {
    input: BoxBatchCursor,
    layout: PatchLayout,
}

struct PatchLayout {
    columns: [usize; 4],
    width: usize,
    from: Timestamp,
    to: Timestamp,
    execution: ExpressionExecution,
}

fn read_iid(value: &Value) -> Result<Iid> {
    match value {
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => Iid::from_slice(bytes),
        _ => Err(invalid(crate::errors::PATCH_IID, "Patch input IID is not sixteen bytes")),
    }
}

impl PatchLayout {
    fn new(
        schema: &Schema,
        columns: [ColumnId; 4],
        from: PatchEndpoint,
        to: PatchEndpoint,
        execution: ExpressionExecution,
    ) -> Result<Self> {
        let scope = execution.scope()?;
        fn bound(
            endpoint: PatchEndpoint,
            lower: bool,
            execution: &ExpressionExecution,
            scope: &rtdb_budget::allocation::AllocationScope,
        ) -> Result<Timestamp> {
            match endpoint {
                PatchEndpoint::Default if !lower => Ok(Timestamp::MAX),
                PatchEndpoint::Default | PatchEndpoint::CurrentTime => execution.context.current_time().as_micros(),
                PatchEndpoint::At(dt) => {
                    let zone = rtdb_value::zone::ZoneId::parse(execution.context.timezone())?;
                    dt.resolve(zone)?.as_micros()
                }
                PatchEndpoint::Parameter(index) => {
                    let value = execution.parameters.get(index.0)?.ok_or_else(|| invalid(crate::errors::PATCH_PARAMETER, "Patch endpoint parameter is absent"))?;
                    scope.reserve(
                        value
                            .retained_bytes()?
                            .checked_add(execution.context.timezone().len())
                            .and_then(|bytes| bytes.checked_mul(8))
                            .and_then(|bytes| bytes.checked_add(16_384))
                            .ok_or_else(|| invalid(crate::errors::PATCH_ENDPOINT_SIZE, "Patch endpoint conversion exceeds addressable memory"))?,
                    )?;
                    rtdb_lang::query_clock_instant(value, execution.context.timezone())?.as_micros()
                }
            }
        }
        let from = bound(from, true, &execution, &scope)?;
        let to = bound(to, false, &execution, &scope)?;
        if from > to {
            scope.reserve(4096)?;
            return Err(Anomaly::from_code(crate::errors::INVALID_VALID_TIMES, "Invalid valid times")
                .with_context("valid-from", serde_json::Value::String(Instant::from(from).to_iso_string()?))
                .with_context("valid-to", serde_json::Value::String(Instant::from(to).to_iso_string()?)));
        }
        let columns = columns.map(|id| schema.position(id).ok_or_else(|| invalid(crate::errors::PATCH_COLUMN, "Patch column is absent")));
        let [iid, vf, vt, doc] = columns;
        Ok(Self { columns: [iid?, vf?, vt?, doc?], width: schema.len(), from, to, execution })
    }
}

#[derive(Clone, Copy)]
struct PatchSpan {
    source: usize,
    from: Timestamp,
    to: Timestamp,
    copy_document: bool,
}

struct PatchTimeline {
    from: Timestamp,
    to: Timestamp,
    current: Option<(usize, Iid, Timestamp)>,
}

impl PatchTimeline {
    fn advance(&mut self, source: usize, iid: Iid, from: Timestamp, to: Timestamp) -> [Option<PatchSpan>; 3] {
        let mut cursor = self.from;
        let mut tail = None;
        if let Some((previous_row, previous, previous_to)) = self.current {
            if iid == previous { cursor = previous_to; }
            else if previous_to < self.to { tail = Some(Self::gap(previous_row, previous_to, self.to)); }
        }
        self.current = Some((source, iid, to));
        [
            tail,
            (from > cursor).then(|| Self::gap(source, cursor, from.min(self.to))),
            Some(PatchSpan { source, from: from.max(self.from), to: to.min(self.to), copy_document: true }),
        ]
    }

    fn finish(self) -> Option<PatchSpan> {
        let (source, _, from) = self.current?;
        (from < self.to).then(|| Self::gap(source, from, self.to))
    }

    fn gap(source: usize, from: Timestamp, to: Timestamp) -> PatchSpan {
        PatchSpan { source, from, to, copy_document: false }
    }
}

impl PatchLayout {
    fn timeline(&self) -> PatchTimeline { PatchTimeline { from: self.from, to: self.to, current: None } }

    fn read_time(&self, value: &Value, upper: bool) -> Result<Timestamp> {
        if upper && matches!(value, Value::Null | Value::Undefined) { return Ok(Timestamp::MAX); }
        rtdb_lang::timestamp_micros(value, self.execution.context.timezone())
    }
}

impl BatchPatchGaps {
    pub fn new(
        input: BoxBatchCursor,
        schema: &Schema,
        columns: [ColumnId; 4],
        from: PatchEndpoint,
        to: PatchEndpoint,
        execution: ExpressionExecution,
    ) -> Result<Self> {
        Ok(Self { input, layout: PatchLayout::new(schema, columns, from, to, execution)? })
    }
}

#[async_trait]
impl BatchCursor for BatchPatchGaps {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        use arrow_array::TimestampMicrosecondArray;
        use rtdb_value::logical::{LogicalType, ScalarType};

        let layout = &self.layout;
        let context = &layout.execution.context;
        let memory = context.memory();
        context.check_cancelled()?;
        let Some(batch) = rtdb_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
        let [iid, valid_from, valid_to, document] = layout.columns;
        let capacity = batch.len.checked_mul(3).ok_or_else(size_error)?;
        let span_bytes = capacity.checked_mul(size_of::<PatchSpan>()).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let _spans = memory.reserve(span_bytes)?;
        let mut spans = Vec::with_capacity(capacity);
        let mut timeline = layout.timeline();
        let read_time = |position, row, upper| -> Result<Timestamp> {
            let column: &Column = &batch.columns[position];
            if let Some(Some((array, _, _, offset))) = column.arrow_cell(row)
                && let Some(times) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                use arrow_array::Array;
                if times.is_valid(offset) && times.timezone().is_some() { return Ok(Timestamp(times.value(offset))); }
            }
            layout.read_time(&column.value(row)?, upper)
        };
        let read_iid = |row| {
            if let Some(Some((array, _, Some(LogicalType::Scalar(ScalarType::FixedSizeBinary(16))), offset))) = batch.columns[iid].arrow_cell(row)
                && let Some(ids) = array.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>() {
                use arrow_array::Array;
                if ids.is_valid(offset) { return Iid::from_slice(ids.value(offset)); }
            }
            read_iid(&batch.columns[iid].value(row)?)
        };
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let id = read_iid(row)?;
            let from = read_time(valid_from, row, false)?;
            let to = read_time(valid_to, row, true)?;
            spans.extend(timeline.advance(row, id, from, to).into_iter().flatten());
        }
        spans.extend(timeline.finish());
        let timestamp_bytes = spans.len().checked_mul(4 * size_of::<i64>()).ok_or_else(size_error)?;
        let output_bound = layout.width.checked_mul(size_of::<Column>() + 512)
            .and_then(|bytes| bytes.checked_add(timestamp_bytes))
            .and_then(|bytes| bytes.checked_add(1024)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(output_bound)?;
        let mut output = Vec::with_capacity(layout.width);
        for position in 0..layout.width {
            context.check_cancelled()?;
            let column = match position {
                index if index == iid || index == document => {
                    let rows = spans.iter().map(|span| {
                        (index == iid || span.copy_document).then_some((0, span.source))
                    });
                    let (column, mut charge) = gather_nullable_column_iter(|_| &batch, rows, position, memory)?;
                    let lease = Arc::get_mut(&mut reservation).expect("Patch output owns its reservation");
                    lease.absorb(Arc::get_mut(&mut charge).expect("A gap gather owns its reservation"))?;
                    column
                }
                index if index == valid_from => times("_valid_from", spans.iter().map(|span| span.from), false),
                index if index == valid_to => times("_valid_to", spans.iter().map(|span| span.to), true),
                _ => Column::Arrow {
                    array: Arc::new(arrow_array::NullArray::new(spans.len())),
                    field: Arc::new(arrow_schema::Field::new("null", arrow_schema::DataType::Null, true)),
                    logical: Some(LogicalType::Null),
                },
            };
            output.push(column);
        }
        context.check_cancelled()?;
        ColumnBatch::settled(output, spans.len(), reservation).map(Some)
    }
}

fn size_error() -> Anomaly { invalid(crate::errors::PATCH_SIZE, "Patch page allocation exceeds addressable memory") }
