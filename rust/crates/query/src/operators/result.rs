use std::{ops::Range, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef};
use rtdb_columnar::{FundedBatch, FundedColumn, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::Schema;
use {rtdb_value::error::Result, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use rtdb_columnar::{Column, ColumnBatch};
use super::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod funding;
use funding::EmittedFunding;

pub struct ResultArrowSchema {
    schema: SchemaRef,
    reservation: Arc<MemoryReservation>,
}

impl ResultArrowSchema {
    pub fn schema(&self) -> &SchemaRef { &self.schema }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    pub fn into_parts(self) -> (SchemaRef, Arc<MemoryReservation>) {
        (self.schema, self.reservation)
    }

    pub fn funded_batch(&self, columns: Vec<FundedColumn>, count: usize) -> Result<FundedBatch> {
        Ok(FundedBatch::from_columns(Arc::clone(&self.schema), columns, count)?
            .with_schema_reservation(Arc::clone(&self.reservation)))
    }

    pub fn funded_batch_with_page_reservation(
        &self,
        columns: Vec<FundedColumn>,
        count: usize,
        page_reservation: Arc<MemoryReservation>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<FundedBatch> {
        let retained = if funding::needs_page_backing(page_reservation.bytes(), page_reservation.backing().len()) {
            memory.reserve_with_backing(0, [page_reservation, Arc::clone(&self.reservation)].into_iter())?
        } else {
            Arc::clone(&self.reservation)
        };
        Ok(FundedBatch::from_columns(Arc::clone(&self.schema), columns, count)?
            .with_schema_reservation(retained))
    }

    pub fn new(
        logical: &Schema, indices: impl Iterator<Item = usize> + Clone, defer: &impl Fn(usize) -> bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let overflow = || invalid(super::errors::BATCH_SIZE, "Output schema allocation bound overflow");
        let bound = indices.clone().try_fold(256usize, |bytes, index| {
            let field = super::field_at(logical, index)?;
            let ty = if defer(index) { 0 } else { field.data_type.retained_bytes()? };
            funding::schema_bound(bytes, ty, field.name.len()).ok_or_else(overflow)
        })?;
        let mut reservation = memory.reserve(bound)?;
        let fields = indices.map(|index| {
            let field = super::field_at(logical, index)?;
            if defer(index) { Ok(ArrowField::new(&field.name, DataType::Null, true)) }
            else { to_field(&field.name, &field.data_type) }
        }).collect::<Result<Vec<_>>>()?;
        let schema = Arc::new(ArrowSchema::new(fields));
        let bytes = schema.fields().iter().try_fold(256usize, |bytes, field| {
            funding::schema_bytes(bytes, field.size()).ok_or_else(overflow)
        })?;
        super::sole(&mut reservation)?.settle_to(bytes)?;
        Ok(Self { schema, reservation })
    }

    pub fn cached<'a>(
        cache: &'a mut Option<Self>, logical: &Schema, memory: &Arc<MemoryBudget>,
    ) -> Result<&'a Self> {
        Ok(match cache {
            Some(schema) => &*schema,
            empty => &*empty.insert(Self::new(logical, 0..logical.len(), &|_| false, memory)?),
        })
    }

    /// Split only after conversion of the entire page so the first window preserves error order.
    pub(crate) fn transport_window(
        &self, batch: &FundedBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<FundedBatch>> {
        if !batch.columns().iter().all(|column| rtdb_columnar::scalar_layout(column.data_type())) {
            return Ok(None);
        }
        if let Some(view) = borrow_window(batch, &rows, memory)? { return Ok(Some(view)); }
        self.compact_window(batch, rows, memory).map(Some)
    }

    fn compact_window(&self, batch: &FundedBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
        let mut sources = batch.columns().iter();
        emit_result_page(self, memory, rows.len(), |field, page| {
            let source = sources.next().ok_or_else(|| super::broken("An output field has no input column"))?;
            let (array, grant) = rtdb_columnar::compact_arrow_rows(source.array().as_ref(), field, rows.clone(), memory)?;
            let (column, residual) = FundedColumn::admit_relayout(array, grant, None, &[], None, false)?;
            if let Some(mut residual) = residual { page.absorb(super::sole(&mut residual)?)?; }
            Ok(column)
        })
    }
}

fn window_overflow() -> rtdb_value::error::Anomaly {
    invalid(super::errors::BATCH_SIZE, "Output window allocation bound overflow")
}

fn borrow_window(
    batch: &FundedBatch, rows: &Range<usize>, memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let bytes = funding::page_bytes(
        batch.num_columns(), size_of::<FundedColumn>() + size_of::<ArrayRef>(), size_of::<FundedBatch>(),
    ).ok_or_else(window_overflow)?;
    let metadata = batch.as_record_batch().columns().iter().try_fold(bytes, |sum, array| {
        sum.checked_add(array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size()))
    }).ok_or_else(window_overflow)?;
    let reservation = memory.reserve_with_backing(metadata, batch.schema_reservation().cloned().into_iter())?;
    let view = batch.slice(rows.start, rows.len())?;
    let owners = batch.columns().iter().flat_map(|column| column.owners().iter().map(|owner| owner.reservation()));
    let charges = rtdb_columnar::distinct_charges(owners.chain(batch.schema_reservation()), memory)?;
    let backing = view.as_record_batch().columns().iter()
        .fold(charges, |bytes, array| bytes.max(array.get_buffer_memory_size()));
    let Some(visible) = visible_bytes(&view, super::batch_shape::excess_backing(backing, 0))? else { return Ok(None); };
    if super::batch_shape::excess_backing(backing, visible) { return Ok(None); }
    Ok(Some(view.with_schema_reservation(reservation)))
}

fn visible_bytes(view: &FundedBatch, count_visible: bool) -> Result<Option<usize>> {
    let mut visible = 0usize;
    for array in view.as_record_batch().columns() {
        if !rtdb_columnar::array_holds_only_rows(array.as_ref())? { return Ok(None); }
        if count_visible {
            let Ok(bytes) = array.to_data().get_slice_memory_size() else { return Ok(None); };
            visible = visible.checked_add(bytes).ok_or_else(window_overflow)?;
        }
    }
    Ok(Some(visible))
}

pub fn check_output_width(schema: &Schema, batch: &ColumnBatch) -> Result<()> {
    if !funding::width_matches(batch.columns.len(), schema.len()) {
        return Err(invalid(super::errors::ROW_WIDTH, "Operator output differs from its declared schema"));
    }
    Ok(())
}

pub fn column_batch(schema: &Schema, memory: &Arc<MemoryBudget>, batch: ColumnBatch) -> Result<FundedBatch> {
    check_output_width(schema, &batch)?;
    let arrow = ResultArrowSchema::new(schema, 0..schema.len(), &|_| false, memory)?;
    cached_column_batch(schema, &arrow, memory, batch)
}

pub fn cached_column_batch(
    schema: &Schema, arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, batch: ColumnBatch,
) -> Result<FundedBatch> {
    emit_columns(schema, arrow, memory, &batch)
}

fn emit_columns(
    schema: &Schema, arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, batch: &ColumnBatch,
) -> Result<FundedBatch> {
    let mut indices = 0..schema.len();
    emit_result_page(arrow, memory, batch.len, |field, page| {
        let index = indices.next().ok_or_else(|| super::broken("An output field has no input column"))?;
        let logical = &super::field_at(schema, index)?.data_type;
        let (array, scratch, emitted) = emit_result_column(batch, index, logical, field, memory)?;
        let (source_array, source_reservation, share_all) = funding::admission(emitted);
        let (column, residual) = FundedColumn::admit_relayout(
            array,
            scratch,
            source_array,
            &[],
            source_reservation,
            share_all,
        )?;
        if let Some(mut residual) = residual {
            page.absorb(super::sole(&mut residual)?)?;
        }
        Ok(column)
    })
}

fn emit_result_page(
    arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, rows: usize,
    mut emit: impl FnMut(&ArrowField, &mut MemoryReservation) -> Result<FundedColumn>,
) -> Result<FundedBatch> {
    let overflow = || invalid(super::errors::BATCH_SIZE, "Output batch allocation bound overflow");
    let fields = arrow.schema.fields();
    let bytes = funding::page_bytes(
        fields.len(), std::mem::size_of::<FundedColumn>(), std::mem::size_of::<FundedBatch>(),
    ).ok_or_else(overflow)?;
    let mut reservation = memory.reserve(bytes)?;
    let page = super::sole(&mut reservation)?;
    let columns = fields.iter().map(|field| emit(field, page)).collect::<Result<Vec<_>>>()?;
    arrow.funded_batch_with_page_reservation(columns, rows, reservation, memory)
}

fn emit_result_column<'a>(
    batch: &'a ColumnBatch, source: usize, logical: &LogicalType, layout: &ArrowField,
    memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>, EmittedFunding<&'a ArrayRef, &'a Arc<MemoryReservation>>)> {
    let column = super::column_at(batch, source)?;
    if let Column::Arrow { logical: Some(_), .. } = column {
        let bound = funding::conform_scratch(layout.size())
            .ok_or_else(|| invalid(super::errors::BATCH_SIZE, "Output batch allocation bound overflow"))?;
        let scratch = memory.reserve(bound)?;
        if let Some(array) = rtdb_columnar::conform_column(column, logical, layout) {
            return Ok(funding::conformed(array, scratch, batch.column_reservation(source)));
        }
    }
    if let Some((array, scratch)) = rtdb_columnar::relayout_output(column, logical, layout, memory)? {
        let original = match column {
            Column::Arrow { array, .. } => Some((array, batch.column_reservation(source))),
            Column::Selected(_) => None,
        };
        return Ok((array, scratch, funding::relayout(original)));
    }
    copy_result_column(column, batch.len, logical, layout, memory)
}

fn copy_result_column<'a>(
    column: &'a Column, rows: usize, logical: &LogicalType, layout: &ArrowField, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>, EmittedFunding<&'a ArrayRef, &'a Arc<MemoryReservation>>)> {
    if let Some((array, scratch)) = column.relayout_floats(rows, layout, memory)? {
        return Ok((array, scratch, EmittedFunding::Copy));
    }
    // The full writer still determines error order and reports original row positions.
    if let Column::Selected(selected) = column
        && let Some(output) = funding::mixed_copy(selected.copy_mixed_result(column, logical, layout, memory))
    {
        return Ok(output);
    }
    let short = rtdb_lang::has_short_integer(logical);
    let mut members = memory.reserve(0)?;
    let (array, scratch) = rtdb_columnar::copy_evaluated_cells(logical, rows, memory,
        |row| column.bound(row), |row| {
            let value = column.value(row)?;
            if !short { return Ok(value); }
            let members = super::sole(&mut members)?;
            rtdb_lang::with_declared_integers(value, logical, &mut |bytes| members.extend(bytes))
        })?;
    Ok((array, scratch, EmittedFunding::Copy))
}

#[cfg(test)]
mod tests;
