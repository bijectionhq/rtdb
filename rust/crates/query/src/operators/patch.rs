use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, gather_nullable_column_iter, times};
use rtdb_plan::{ColumnId, PatchEndpoint, Schema};
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{instant_text::Instant, value::Value}};

use super::{expression_execution::ExpressionExecution, invalid};

#[path = "patch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod patch_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeline;
use timeline::{PatchSpan, PatchTimeline};

pub struct BatchPatchGaps {
    input: Option<BoxBatchCursor>,
    layout: PatchLayout,
    timeline: PatchTimeline<Iid>,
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
        _ => Err(invalid(super::errors::PATCH_IID, "Patch input IID is not sixteen bytes")),
    }
}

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
            let zone = rtdb_storage_encoding::zone::ZoneId::parse(execution.context.timezone())?;
            dt.resolve(zone)?.as_micros()
        }
        PatchEndpoint::Parameter(index) => {
            let value = execution.parameters.get(index.0)?.ok_or_else(|| invalid(super::errors::PATCH_PARAMETER, "Patch endpoint parameter is absent"))?;
            let bytes = patch_step::parameter_bytes(value.retained_bytes()?, execution.context.timezone().len())
                .ok_or_else(|| invalid(super::errors::PATCH_ENDPOINT_SIZE, "Patch endpoint conversion exceeds addressable memory"))?;
            scope.reserve(bytes)?;
            rtdb_lang::query_clock_instant(value, execution.context.timezone())?.as_micros()
        }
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
        let from = bound(from, true, &execution, &scope)?;
        let to = bound(to, false, &execution, &scope)?;
        if !patch_step::valid_interval(from.0, to.0) {
            scope.reserve(4096)?;
            return Err(Anomaly::from_code(super::errors::INVALID_VALID_TIMES, "Invalid valid times")
                .with_context("valid-from", serde_json::Value::String(Instant::from(from).to_iso_string()?))
                .with_context("valid-to", serde_json::Value::String(Instant::from(to).to_iso_string()?)));
        }
        let columns = columns.map(|id| schema.position(id).ok_or_else(|| invalid(super::errors::PATCH_COLUMN, "Patch column is absent")));
        let [iid, vf, vt, doc] = columns;
        Ok(Self { columns: [iid?, vf?, vt?, doc?], width: schema.len(), from, to, execution })
    }
}

impl PatchLayout {
    fn timeline(&self) -> PatchTimeline<Iid> { PatchTimeline::over(self.from, self.to) }

    fn read_time(&self, value: &Value, upper: bool) -> Result<Timestamp> {
        if patch_step::open_end(upper, matches!(value, Value::Null | Value::Undefined)) { return Ok(Timestamp::MAX); }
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
        let layout = PatchLayout::new(schema, columns, from, to, execution)?;
        let timeline = layout.timeline();
        Ok(Self { input: Some(input), layout, timeline })
    }
}

fn batch_iid(batch: &ColumnBatch, position: usize, row: usize) -> Result<Iid> {
    use arrow_array::Array;
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

    let ids = super::column_at(batch, position)?;
    if let Some(Some((array, _, Some(LogicalType::Scalar(ScalarType::FixedSizeBinary(16))), offset))) = ids.arrow_cell(row)
        && let Some(ids) = array.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>()
        && ids.is_valid(offset)
    {
        return Iid::from_slice(ids.value(offset));
    }
    read_iid(&ids.value(row)?)
}

fn iid_column(spans: &[PatchSpan<Iid>]) -> Result<Column> {
    use arrow_array::builder::FixedSizeBinaryBuilder;
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

    let mut values = FixedSizeBinaryBuilder::with_capacity(spans.len(), 16);
    for span in spans {
        values.append_value(span.iid.0).map_err(|error| invalid(super::errors::PATCH_IID, error.to_string()))?;
    }
    Ok(Column::Arrow {
        array: Arc::new(values.finish()),
        field: Arc::new(arrow_schema::Field::new("_iid", arrow_schema::DataType::FixedSizeBinary(16), false)),
        logical: Some(LogicalType::Scalar(ScalarType::FixedSizeBinary(16))),
    })
}

impl PatchLayout {
    fn batch_time(&self, batch: &ColumnBatch, position: usize, row: usize, upper: bool) -> Result<Timestamp> {
        use arrow_array::{Array, TimestampMicrosecondArray};

        let column = super::column_at(batch, position)?;
        if let Some(Some((array, _, _, offset))) = column.arrow_cell(row)
            && let Some(times) = array.as_any().downcast_ref::<TimestampMicrosecondArray>()
            && patch_step::direct_time(times.is_valid(offset), times.timezone().is_some())
        {
            return Ok(Timestamp(times.value(offset)));
        }
        self.read_time(&column.value(row)?, upper)
    }

    fn extend_spans(&self, batch: &ColumnBatch, timeline: &mut PatchTimeline<Iid>, spans: &mut Vec<PatchSpan<Iid>>) -> Result<()> {
        let [iid, valid_from, valid_to, _] = self.columns;
        for row in 0..batch.len {
            self.execution.context.check_cancelled_at(row)?;
            let id = batch_iid(batch, iid, row)?;
            let from = self.batch_time(batch, valid_from, row, false)?;
            let to = self.batch_time(batch, valid_to, row, true)?;
            let (tail, gap, patched) = timeline.advance(row, id, from, to, |first: Iid, second: Iid| first == second);
            spans.extend(tail.into_iter().chain(gap).chain([patched]));
        }
        Ok(())
    }

    fn span_column(&self, position: usize, spans: &[PatchSpan<Iid>]) -> Result<Column> {
        let [iid, valid_from, valid_to, _] = self.columns;
        Ok(match position {
            index if index == iid => iid_column(spans)?,
            index if index == valid_from => times("_valid_from", spans.iter().map(|span| span.from), false),
            index if index == valid_to => times("_valid_to", spans.iter().map(|span| span.to), true),
            _ => Column::Arrow {
                array: Arc::new(arrow_array::NullArray::new(spans.len())),
                field: Arc::new(arrow_schema::Field::new("null", arrow_schema::DataType::Null, true)),
                logical: Some(rtdb_storage_encoding::logical::LogicalType::Null),
            },
        })
    }

    fn output(&self, batch: Option<&ColumnBatch>, spans: &[PatchSpan<Iid>]) -> Result<ColumnBatch> {
        let context = &self.execution.context;
        let memory = context.memory();
        let [_, _, _, document] = self.columns;
        let bound = patch_step::output_bytes(self.width, size_of::<Column>() + 512, spans.len()).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(bound)?;
        let mut output = Vec::with_capacity(self.width);
        for position in 0..self.width {
            context.check_cancelled()?;
            let column = if let Some(input) = patch_step::gather_document(position, document, batch) {
                let rows = spans.iter().map(|span| patch_step::document_row(span.document));
                let (column, mut charge) = gather_nullable_column_iter(|_| input, rows, position, memory)?;
                let lease = super::sole(&mut reservation)?;
                lease.absorb(super::sole(&mut charge)?)?;
                column
            } else {
                self.span_column(position, spans)?
            };
            output.push(column);
        }
        context.check_cancelled()?;
        ColumnBatch::settled(output, spans.len(), reservation)
    }
}

#[async_trait]
impl BatchCursor for BatchPatchGaps {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let layout = &self.layout;
        let context = &layout.execution.context;
        let memory = context.memory();
        context.check_cancelled()?;
        let Some(input) = self.input.as_mut() else { return Ok(None) };
        let batch = rtdb_columnar::poll_nested_batch(input.as_mut()).await?;
        if batch.is_none() {
            self.input = None;
        }
        let capacity = patch_step::span_capacity(batch.as_ref().map(|page| page.len)).ok_or_else(size_error)?;
        let span_bytes = patch_step::scaled_bytes(capacity, size_of::<PatchSpan<Iid>>(), 4096).ok_or_else(size_error)?;
        let _spans = memory.reserve(span_bytes)?;
        let mut spans = Vec::with_capacity(capacity);
        if let Some(batch) = &batch {
            layout.extend_spans(batch, &mut self.timeline, &mut spans)?;
        } else {
            spans.extend(self.timeline.finish());
        }
        if patch_step::finished(batch.is_some(), spans.len()) { return Ok(None); }
        layout.output(batch.as_ref(), &spans).map(Some)
    }
}

fn size_error() -> Anomaly { invalid(super::errors::PATCH_SIZE, "Patch page allocation exceeds addressable memory") }
