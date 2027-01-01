use std::{mem::size_of, ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, ListArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field as ArrowField};
use crate::{FundedBitmapBuilder, FundedBufferBuilder, FundedColumn};
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_storage_encoding::logical::LogicalType, rtdb_value::error::Result};

use crate::batch::{
    ApplyOuterSpans, ApplyRowSelection, Column, ColumnBatch, RowExpansion, SelectedColumn, SelectedRows, StoredVector,
    expanded_column, expansion_source, stable_read_layout,
};
use crate::memory::sole_charge;
use crate::row_runs::RowRuns;
use crate::{BatchWork, invalid, size_error};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod apply_step;

struct ApplySpan {
    outer: usize,
    page: Option<usize>,
}

pub struct ApplySpans {
    spans: RowRuns<ApplySpan>,
    reservation: Arc<MemoryReservation>,
}

impl ApplySpans {
    fn len(&self) -> usize {
        self.spans.rows()
    }

    pub(super) fn reservation(&self) -> &Arc<MemoryReservation> {
        &self.reservation
    }

    pub(super) fn outer(&self, row: usize) -> usize {
        self.spans.item(self.spans.at(row)).outer
    }

    pub(super) fn outer_range(&self, rows: Range<usize>) -> Option<Range<usize>> {
        self.spans.stepping(rows.start, rows.end, |span| span.outer)
    }
}

impl ApplyOuterSpans for ApplySpans {
    fn reservation(&self) -> &Arc<MemoryReservation> { self.reservation() }
    fn outer(&self, row: usize) -> usize { self.outer(row) }
    fn outer_range(&self, rows: Range<usize>) -> Option<Range<usize>> { self.outer_range(rows) }
}

enum ApplyVector {
    Arrow(usize),
    Selected { first_source: usize, rows: SelectedRows, owners: Vec<Arc<MemoryReservation>> },
}

#[derive(Clone)]
pub struct ApplySelection {
    spans: Arc<ApplySpans>,
    vectors: Arc<Vec<ApplyVector>>,
    rows: Range<usize>,
}

impl ApplySelection {
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn retained_bytes(&self) -> Result<usize> {
        let bytes = self.vectors.capacity().checked_mul(size_of::<ApplyVector>()).ok_or_else(size_error)?;
        self.vectors.iter().try_fold(bytes, |bytes, vector| match vector {
            ApplyVector::Arrow(_) => Ok(bytes),
            ApplyVector::Selected { owners, .. } => {
                apply_step::kept_after(bytes, owners.capacity(), size_of::<Arc<MemoryReservation>>()).ok_or_else(size_error)
            }
        })
    }

    pub(super) fn owners(&self) -> impl Iterator<Item = &Arc<MemoryReservation>> {
        std::iter::once(&self.spans.reservation).chain(self.vectors.iter().flat_map(|vector| match vector {
            ApplyVector::Arrow(_) => &[],
            ApplyVector::Selected { owners, .. } => owners.as_slice(),
        }))
    }

    pub(super) fn slice(&self, rows: &Range<usize>) -> Option<Self> {
        Some(Self { rows: crate::row_window::rows_below(&self.rows, rows)?, ..self.clone() })
    }

    #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "A span names a page of its own output and ends with it, and a missing row must not read as null.")]
    fn position(&self, span: &ApplySpan, offset: usize) -> (usize, usize) {
        let Some(vector) = span.page else {
            return (0, 0);
        };
        match &self.vectors[vector] {
            ApplyVector::Arrow(source) => (*source, offset),
            ApplyVector::Selected { first_source, rows, .. } => {
                let (source, row) = rows.get(offset).expect("The dependent selection covers its page");
                (first_source + source, row)
            }
        }
    }

    pub(super) fn get(&self, row: usize) -> Option<(usize, usize)> {
        let (span, place) = self.spans.spans.place(apply_step::row_at(self.rows.start, self.rows.end, row)?);
        Some(self.position(self.spans.spans.item(span), place))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let spans = &self.spans.spans;
        (spans.at(self.rows.start)..spans.count())
            .take_while(move |&index| spans.start(index) < self.rows.end)
            .flat_map(move |index| {
                let span = spans.item(index);
                let (from, to) = spans.part(index, self.rows.start, self.rows.end);
                (from..to).map(move |offset| self.position(span, offset))
            })
    }

    pub(super) fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        let start = self.rows.start + rows.start;
        let end = self.rows.start + rows.end;
        let (span, place) = self.spans.spans.place(start);
        if !self.spans.spans.reaches(span, end) {
            return None;
        }
        let (from, to) = apply_step::page_rows(place, start, end)?;
        let rows = from..to;
        match self.vectors.get(self.spans.spans.item(span).page?)? {
            ApplyVector::Arrow(source) => Some((*source, rows)),
            ApplyVector::Selected { first_source, rows: input, .. } => {
                let (source, rows) = input.contiguous(rows)?;
                Some((first_source + source, rows))
            }
        }
    }
}

impl ApplyRowSelection for ApplySelection {
    fn len(&self) -> usize { self.len() }
    fn retained_bytes(&self) -> Result<usize> { self.retained_bytes() }
    fn owners(&self) -> Box<dyn Iterator<Item = &Arc<MemoryReservation>> + '_> { Box::new(self.owners()) }
    fn slice(&self, rows: &Range<usize>) -> Option<Arc<dyn ApplyRowSelection>> {
        Some(Arc::new(self.slice(rows)?))
    }
    fn get(&self, row: usize) -> Option<(usize, usize)> { self.get(row) }
    fn iter(&self) -> Box<dyn Iterator<Item = (usize, usize)> + '_> { Box::new(self.iter()) }
    fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> { self.contiguous(rows) }
}

pub struct ApplyPages {
    spans: Arc<ApplySpans>,
    pages: Vec<ColumnBatch>,
    pages_reservation: Arc<MemoryReservation>,
}

fn unprojected(spans: &mut Arc<ApplySpans>) -> Result<&mut ApplySpans> {
    Arc::get_mut(spans).ok_or_else(|| invalid(crate::errors::SHARED_ALLOCATION_RESERVATION, "Apply spans were shared before their projection"))
}

fn admit(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = sole_charge(reservation)?;
    lease.extend(bytes)
}

impl ApplyPages {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        let spans = Arc::new(ApplySpans { spans: RowRuns::new(), reservation: memory.reserve(256)? });
        Ok(Self { spans, pages: Vec::new(), pages_reservation: memory.reserve(256)? })
    }

    pub fn len(&self) -> usize {
        self.spans.len()
    }

    pub fn end_after(&self, rows: usize) -> Result<usize> {
        apply_step::end_after(self.len(), rows)
            .ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Apply output has too many rows"))
    }

    pub fn push(&mut self, outer: usize, page: Option<ColumnBatch>) -> Result<()> {
        let rows = apply_step::span_rows(page.as_ref().map(|page| page.len));
        self.end_after(rows)?;
        let spans = unprojected(&mut self.spans)?;
        admit(&mut spans.reservation, 4 * RowRuns::<ApplySpan>::RUN_BYTES)?;
        let page = if let Some(page) = page {
            admit(&mut self.pages_reservation, 4 * size_of::<ColumnBatch>())?;
            let index = self.pages.len();
            self.pages.push(page);
            Some(index)
        } else {
            None
        };
        if spans.spans.push(rows, ApplySpan { outer, page }) { Ok(()) } else { Err(size_error()) }
    }

    pub fn span_count(&self) -> usize {
        self.spans.spans.count()
    }

    pub fn repeat(&mut self, outer: usize, spans: Range<usize>, context: &dyn BatchWork) -> Result<()> {
        for index in spans {
            context.check_cancelled_at(index)?;
            if index >= self.span_count() {
                return Err(invalid(crate::errors::COLUMN_ROW, "A repeated Apply span is outside its output"));
            }
            let (rows, page) = (self.spans.spans.length(index), self.spans.spans.item(index).page);
            self.end_after(rows)?;
            let spans = unprojected(&mut self.spans)?;
            admit(&mut spans.reservation, 4 * RowRuns::<ApplySpan>::RUN_BYTES)?;
            if !spans.spans.push(rows, ApplySpan { outer, page }) { return Err(size_error()); }
        }
        Ok(())
    }

    pub fn joined(
        &self,
        outer: &ColumnBatch,
        width: usize,
        context: &dyn BatchWork,
    ) -> Result<ColumnBatch> {
        let memory = context.memory();
        let mut output = ColumnBatch::settled(Vec::new(), self.len(), memory.reserve(256)?)?;
        self.append_outer(outer, context, &mut output)?;
        for position in 0..width {
            context.check_cancelled()?;
            let (column, charge) = self.dependent_column(position, memory)?;
            output.append_column(column, charge, memory)?;
        }
        Ok(output)
    }

    fn append_outer(&self, outer: &ColumnBatch, context: &dyn BatchWork, output: &mut ColumnBatch) -> Result<()> {
        let memory = context.memory();
        let outer_span = self.spans.outer_range(0..self.len());
        let expansion = RowExpansion::ApplyOuter(Arc::clone(&self.spans) as Arc<dyn ApplyOuterSpans>);
        for (position, column) in outer.columns.iter().enumerate() {
            context.check_cancelled()?;
            let view = outer_span.as_ref()
                .map(|rows| crate::spans::lend_column_span(outer, position, rows.clone(), memory))
                .transpose()?.flatten();
            let (column, charge) = match view {
                Some(view) => view,
                None => expanded_column(
                    column,
                    outer.column_reservation(position),
                    &expansion,
                    self.len(),
                    memory,
                )?,
            };
            output.append_column(column, charge, memory)?;
        }
        Ok(())
    }

    pub fn dependent_column(
        &self,
        position: usize,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        if self.span_count() == 1
            && let Some(page) = self.spans.spans.item(0).page.and_then(|page| self.pages.get(page))
            && let Some(view) = crate::spans::lend_column_span(page, position, 0..self.len(), memory)?
        {
            return Ok(view);
        }
        self.column(position, memory)
    }

    fn column(&self, position: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
        let bytes = apply_step::column_charge(self.pages.len(), size_of::<ApplyVector>()).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(bytes)?;
        let mut vectors = Vec::with_capacity(self.pages.len());
        let mut sources = vec![None];
        for page in &self.pages {
            let (column, owner) = (page.column_at(position)?, page.column_reservation(position));
            let vector = match column {
                Column::Arrow { array, field, logical } => {
                    admit_vector(&mut reservation, logical.as_ref())?;
                    let index = sources.len();
                    sources.push(expansion_source(array, field, logical, owner));
                    ApplyVector::Arrow(index)
                }
                Column::Selected(selected) => selected_vector(selected, owner, &mut sources, &mut reservation)?,
            };
            vectors.push(vector);
        }
        let cells = SelectedRows::Apply(Arc::new(ApplySelection {
            spans: Arc::clone(&self.spans),
            vectors: Arc::new(vectors),
            rows: 0..self.len(),
        }));
        Ok((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), reservation))
    }
}

/// Adds the sources of a selected page to `sources`, and keeps `owner` and the owners of its cells with the vector.
fn selected_vector(
    selected: &SelectedColumn, owner: &Arc<MemoryReservation>, sources: &mut Vec<Option<StoredVector>>,
    reservation: &mut Arc<MemoryReservation>,
) -> Result<ApplyVector> {
    let first_source = sources.len();
    for source in selected.sources.iter() {
        admit_vector(reservation, source.as_ref().and_then(|(_, _, logical, _)| logical.as_ref()))?;
        sources.push(source.as_ref().map(|(array, field, logical, custody)| {
            (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(custody.as_ref().unwrap_or(owner))))
        }));
    }
    let others = selected.cells.expansion_owners().count();
    let (count, bytes) = apply_step::owner_list(others, size_of::<Arc<MemoryReservation>>()).ok_or_else(size_error)?;
    admit(reservation, bytes)?;
    let mut owners = Vec::with_capacity(count);
    owners.push(Arc::clone(owner));
    owners.extend(selected.cells.expansion_owners().cloned());
    Ok(ApplyVector::Selected { first_source, rows: selected.cells.clone(), owners })
}

fn admit_vector(reservation: &mut Arc<MemoryReservation>, logical: Option<&LogicalType>) -> Result<()> {
    let bytes = apply_step::vector_charge(
        logical.map_or(Ok(0), LogicalType::retained_bytes)?,
        size_of::<Option<StoredVector>>(),
    )
    .ok_or_else(size_error)?;
    admit(reservation, bytes)
}

/// Whether every read of the column has one layout, so that its array can stand as the child of a list.
fn is_stable(column: &Column) -> bool {
    matches!(column, Column::Arrow { field, logical: Some(ty), .. } if stable_read_layout(ty, field))
}

type ListChild = (Arc<ArrowField>, ArrayRef);

impl ApplyPages {
    pub fn append_lists(
        &self,
        batch: &mut ColumnBatch,
        offsets: Vec<i32>,
        valid: Vec<bool>,
        name: &str,
        data_type: &LogicalType,
        mut reservation: Arc<MemoryReservation>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        let type_bytes = apply_step::fourfold(data_type.retained_bytes()?).ok_or_else(size_error)?;
        admit(&mut reservation, type_bytes)?;
        let physical = crate::to_field(name, data_type)?;
        let DataType::List(item) = physical.data_type() else {
            return Err(invalid(crate::errors::COLUMN_LIST, "Expected a list result field"));
        };
        let (item, child) = self.list_child(item, &mut reservation, memory)?;
        admit(&mut reservation, apply_step::fourfold(item.size()).ok_or_else(size_error)?)?;
        let credit = Credit::new(memory);
        let mut offset_builder = FundedBufferBuilder::<i32>::with_capacity(&credit, offsets.len())?;
        offset_builder.append_slice(&offsets)?;
        let (offsets_scalar, _offsets_owner) = offset_builder.finish_scalar();
        let offsets = OffsetBuffer::new(offsets_scalar);
        let mut null_builder = FundedBitmapBuilder::with_capacity(&credit, valid.len())?;
        null_builder.append_slice(&valid)?;
        let (nulls, _nulls_owner) = null_builder.finish_null_buffer();
        let array =
            ListArray::try_new(item, offsets, child, nulls).map_err(|error| invalid(crate::errors::COLUMN_LIST, error.to_string()))?;
        let field = Arc::new(ArrowField::new(
            physical.name(),
            array.data_type().clone(),
            apply_step::is_nullable(physical.is_nullable(), array.null_count()),
        ));
        let logical = crate::from_field(&field)?;
        batch.append_funded_column(
            Column::Arrow { array: Arc::new(array), field, logical: Some(logical) },
            reservation,
            memory,
        )
    }

    fn list_child(&self, item: &Arc<ArrowField>, reservation: &mut Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<ListChild> {
        if self.pages.is_empty() {
            return Ok((Arc::clone(item), arrow_array::new_empty_array(item.data_type())));
        }
        if let Some(child) = self.lent_child(item, reservation)? {
            return Ok(child);
        }

        self.selected_child(item, memory)
    }

    fn selected_child(&self, item: &Arc<ArrowField>, memory: &Arc<MemoryBudget>) -> Result<ListChild> {
        let (column, _inventory) = self.column(0, memory)?;
        let Column::Selected(selected) = column else {
            return Err(invalid(crate::errors::COLUMN_LIST, "Apply documents are Arrow structs"));
        };
        if let Some(child) = self.uniform_child(&selected, item, memory)? {
            return Ok(child);
        }
        let (array, field, charge) = selected.list_values(item.name(), memory)?;
        Ok((field, Arc::clone(FundedColumn::admit_transport(array, charge, None)?.array())))
    }

    /// The array of the only page, where it can be lent as it stands.
    fn lent_child(&self, item: &Arc<ArrowField>, reservation: &mut Arc<MemoryReservation>) -> Result<Option<ListChild>> {
        let Some((page, column)) = self.first_column() else { return Ok(None); };
        let Column::Arrow { array, field, .. } = column else { return Ok(None) };
        let descriptors = apply_step::descriptor_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
        admit(reservation, apply_step::fourfold(descriptors).ok_or_else(size_error)?)?;
        let lent = FundedColumn::admit_transport(Arc::clone(array), Arc::clone(page.column_reservation(0)), None)?;
        Ok(Some((Arc::new(field.as_ref().clone().with_name(item.name())), Arc::clone(lent.array()))))
    }

    fn first_column(&self) -> Option<(&ColumnBatch, &Column)> {
        let page = self.pages.first()?;
        let column = page.columns.first()?;
        let sole = apply_step::is_one_page(self.span_count(), self.pages.len());
        apply_step::lend_page(sole, is_stable(column)).then_some((page, column))
    }

    fn stable_pages(&self) -> bool {
        self.pages.iter().all(|page| page.columns.first().is_some_and(is_stable))
    }

    /// The rows of all pages in one array of one layout. `None` where the pages have several, or no memory is left for it.
    fn uniform_child(&self, selected: &SelectedColumn, item: &Arc<ArrowField>, memory: &Arc<MemoryBudget>) -> Result<Option<ListChild>> {
        if !self.stable_pages() {
            return Ok(None);
        }
        self.gather_fragment(selected, item, memory)
    }

    fn gather_fragment(&self, selected: &SelectedColumn, item: &Arc<ArrowField>, memory: &Arc<MemoryBudget>) -> Result<Option<ListChild>> {
        match selected.uniform_fragment_vector(0..self.len(), memory) {
            Ok(Some(((array, field, _), charge))) => {
                let field = Arc::new(field.as_ref().clone().with_name(item.name()));
                Ok(Some((field, Arc::clone(FundedColumn::admit_transport(array, charge, None)?.array()))))
            }
            Ok(None) => Ok(None),
            Err(error) if error.is_memory_exhausted() => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use rtdb_storage_encoding::{logical::ScalarType, value::Value};

    #[test]
    fn dependent_columns_share_page_spans_across_slicing_and_source_drop() {
        let memory = MemoryBudget::new(1 << 20);
        let logical = LogicalType::Scalar(ScalarType::I64);
        let field = Arc::new(crate::to_field("value", &logical).unwrap());
        let page = |values: Vec<i64>| {
            let len = values.len();
            let array = Arc::new(Int64Array::from(values));
            let columns = (0..2)
                .map(|_| Column::Arrow {
                    array: array.clone(),
                    field: Arc::clone(&field),
                    logical: Some(logical.clone()),
                })
                .collect();
            ColumnBatch::settled(columns, len, memory.reserve(4096).unwrap()).unwrap()
        };
        let mut pages = ApplyPages::new(&memory).unwrap();
        pages.push(0, Some(page(vec![11, 12]))).unwrap();
        pages.push(1, None).unwrap();
        pages.push(2, Some(page(vec![21, 22]))).unwrap();
        let (first, first_charge) = pages.dependent_column(0, &memory).unwrap();
        let (second, second_charge) = pages.dependent_column(1, &memory).unwrap();
        let Column::Selected(first) = first else { panic!("Expected a dependent selection") };
        let Column::Selected(mut second) = second else { panic!("Expected a dependent selection") };
        let (SelectedRows::Apply(first_rows), SelectedRows::Apply(second_rows)) = (&first.cells, &second.cells) else {
            panic!("Expected the shared page spans")
        };
        assert!(Arc::ptr_eq(first_rows.owners().next().unwrap(), second_rows.owners().next().unwrap()));
        assert_eq!(pages.spans.spans.count(), 3);
        second.cells = second.cells.slice(1..4).unwrap();
        drop(pages);
        let second = Column::Selected(second);
        let values = (0..3).map(|row| second.value(row).unwrap()).collect::<Vec<_>>();
        assert_eq!(values, [Value::I64(12), Value::Null, Value::I64(21)]);
        drop((first, first_charge, second, second_charge));
        assert_eq!(memory.used_bytes(), 0);
    }
}
