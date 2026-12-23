use std::{mem::size_of, ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, ListArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field as ArrowField};
use crate::{FundedBitmapBuilder, FundedBufferBuilder, FundedColumn};
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{logical::LogicalType, error::Result};

use crate::batch::{
    Column, ColumnBatch, RowExpansion, SelectedColumn, SelectedRows, StoredVector, expanded_column, expansion_source,
    stable_read_layout,
};
use crate::memory::sole_charge;
use crate::{BatchWork, invalid, size_error};

struct ApplySpan {
    end: usize,
    outer: usize,
    page: Option<usize>,
}

pub struct ApplySpans {
    spans: Vec<ApplySpan>,
    reservation: Arc<MemoryReservation>,
}

impl ApplySpans {
    fn len(&self) -> usize {
        self.spans.last().map_or(0, |span| span.end)
    }

    #[allow(clippy::indexing_slicing, reason = "A span comes from `index`, which returns at most the number of spans.")]
    fn start(&self, index: usize) -> usize {
        index.checked_sub(1).map_or(0, |previous| self.spans[previous].end)
    }

    fn index(&self, row: usize) -> usize {
        self.spans.partition_point(|span| span.end <= row)
    }

    pub(super) fn reservation(&self) -> &Arc<MemoryReservation> {
        &self.reservation
    }

    #[allow(clippy::indexing_slicing, reason = "The spans cover every row of the output, and a row past them has no outer row.")]
    pub(super) fn outer(&self, row: usize) -> usize {
        self.spans[self.index(row)].outer
    }

    pub(super) fn outer_range(&self, rows: Range<usize>) -> Option<Range<usize>> {
        if rows.is_empty() {
            return None;
        }
        let first = self.index(rows.start);
        let last = self.index(rows.end - 1);
        let spans = self.spans.get(first..=last)?;
        let outer = spans.first()?.outer;
        (spans.len() == rows.len()
            && spans.iter().enumerate().all(|(index, span)| span.outer == outer + index))
        .then(|| outer..outer + rows.len())
    }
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
            ApplyVector::Selected { owners, .. } => bytes
                .checked_add(owners.capacity().checked_mul(size_of::<Arc<MemoryReservation>>()).ok_or_else(size_error)?)
                .ok_or_else(size_error),
        })
    }

    pub(super) fn owners(&self) -> impl Iterator<Item = &Arc<MemoryReservation>> {
        std::iter::once(&self.spans.reservation).chain(self.vectors.iter().flat_map(|vector| match vector {
            ApplyVector::Arrow(_) => &[],
            ApplyVector::Selected { owners, .. } => owners.as_slice(),
        }))
    }

    pub(super) fn slice(&self, rows: Range<usize>) -> Self {
        Self { rows: self.rows.start + rows.start..self.rows.start + rows.end, ..self.clone() }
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

    #[allow(clippy::indexing_slicing, reason = "The spans cover every row of the output.")]
    pub(super) fn get(&self, row: usize) -> Option<(usize, usize)> {
        if row >= self.len() {
            return None;
        }
        let row = self.rows.start + row;
        let index = self.spans.index(row);
        Some(self.position(&self.spans.spans[index], row - self.spans.start(index)))
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let first = self.spans.index(self.rows.start);
        self.spans
            .spans
            .iter()
            .enumerate()
            .skip(first)
            .take_while(|&(index, _)| self.spans.start(index) < self.rows.end)
            .flat_map(move |(index, span)| {
                let start = self.spans.start(index);
                let rows = self.rows.start.saturating_sub(start)..span.end.min(self.rows.end) - start;
                rows.map(move |offset| self.position(span, offset))
            })
    }

    pub(super) fn contiguous(&self, rows: Range<usize>) -> Option<(usize, Range<usize>)> {
        let start = self.rows.start + rows.start;
        let end = self.rows.start + rows.end;
        let index = self.spans.index(start);
        let span = self.spans.spans.get(index)?;
        if end > span.end {
            return None;
        }
        let start_of_page = self.spans.start(index);
        let rows = start - start_of_page..end - start_of_page;
        match self.vectors.get(span.page?)? {
            ApplyVector::Arrow(source) => Some((*source, rows)),
            ApplyVector::Selected { first_source, rows: input, .. } => {
                let (source, rows) = input.contiguous(rows)?;
                Some((first_source + source, rows))
            }
        }
    }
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
    lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)
}

impl ApplyPages {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        let spans = Arc::new(ApplySpans { spans: Vec::new(), reservation: memory.reserve(256)? });
        Ok(Self { spans, pages: Vec::new(), pages_reservation: memory.reserve(256)? })
    }

    pub fn len(&self) -> usize {
        self.spans.len()
    }

    pub fn end_after(&self, rows: usize) -> Result<usize> {
        self.len()
            .checked_add(rows)
            .filter(|rows| *rows <= i32::MAX as usize)
            .ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Apply output has too many rows"))
    }

    pub fn push(&mut self, outer: usize, page: Option<ColumnBatch>) -> Result<()> {
        let end = self.end_after(page.as_ref().map_or(1, |page| page.len))?;
        let spans = unprojected(&mut self.spans)?;
        admit(&mut spans.reservation, 4 * size_of::<ApplySpan>())?;
        let page = if let Some(page) = page {
            admit(&mut self.pages_reservation, 4 * size_of::<ColumnBatch>())?;
            let index = self.pages.len();
            self.pages.push(page);
            Some(index)
        } else {
            None
        };
        spans.spans.push(ApplySpan { end, outer, page });
        Ok(())
    }

    pub fn span_count(&self) -> usize {
        self.spans.spans.len()
    }

    pub fn repeat(&mut self, outer: usize, spans: Range<usize>, context: &dyn BatchWork) -> Result<()> {
        for index in spans {
            context.check_cancelled_at(index)?;
            let span = self.spans.spans.get(index)
                .ok_or_else(|| invalid(crate::errors::COLUMN_ROW, "A repeated Apply span is outside its output"))?;
            let end = self.end_after(span.end - self.spans.start(index))?;
            let page = span.page;
            let spans = unprojected(&mut self.spans)?;
            admit(&mut spans.reservation, 4 * size_of::<ApplySpan>())?;
            spans.spans.push(ApplySpan { end, outer, page });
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
        let outer_span = self.spans.outer_range(0..self.len());
        let expansion = RowExpansion::ApplyOuter(Arc::clone(&self.spans));
        let mut output = ColumnBatch::settled(Vec::new(), self.len(), memory.reserve(256)?)?;
        for (position, column) in outer.columns.iter().enumerate() {
            context.check_cancelled()?;
            let view = match &outer_span {
                Some(rows) => crate::spans::lend_column_span(outer, position, rows.clone(), memory)?,
                None => None,
            };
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
        for position in 0..width {
            context.check_cancelled()?;
            let (column, charge) = self.dependent_column(position, memory)?;
            output.append_column(column, charge, memory)?;
        }
        Ok(output)
    }

    pub fn dependent_column(
        &self,
        position: usize,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        if let [span] = self.spans.spans.as_slice()
            && let Some(page) = span.page.and_then(|page| self.pages.get(page))
            && let Some(view) = crate::spans::lend_column_span(page, position, 0..self.len(), memory)?
        {
            return Ok(view);
        }
        self.column(position, memory)
    }

    fn column(&self, position: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
        let bytes = self
            .pages
            .len()
            .checked_mul(size_of::<ApplyVector>())
            .and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(size_error)?;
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
                Column::Selected(selected) => {
                    let first_source = sources.len();
                    for source in selected.sources.iter() {
                        admit_vector(
                            &mut reservation,
                            source.as_ref().and_then(|(_, _, logical, _)| logical.as_ref()),
                        )?;
                        sources.push(source.as_ref().map(|(array, field, logical, custody)| {
                            (
                                Arc::clone(array),
                                Arc::clone(field),
                                logical.clone(),
                                Some(Arc::clone(custody.as_ref().unwrap_or(owner))),
                            )
                        }));
                    }
                    let count = selected.cells.expansion_owners().count().checked_add(1).ok_or_else(size_error)?;
                    admit(
                        &mut reservation,
                        count.checked_mul(size_of::<Arc<MemoryReservation>>()).ok_or_else(size_error)?,
                    )?;
                    let mut owners = Vec::with_capacity(count);
                    owners.push(Arc::clone(owner));
                    owners.extend(selected.cells.expansion_owners().cloned());
                    ApplyVector::Selected { first_source, rows: selected.cells.clone(), owners }
                }
            };
            vectors.push(vector);
        }
        let cells = SelectedRows::Apply(ApplySelection {
            spans: Arc::clone(&self.spans),
            vectors: Arc::new(vectors),
            rows: 0..self.len(),
        });
        Ok((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), reservation))
    }
}

fn admit_vector(reservation: &mut Arc<MemoryReservation>, logical: Option<&LogicalType>) -> Result<()> {
    let bytes = logical
        .map_or(Ok(0), LogicalType::retained_bytes)?
        .checked_add(4 * size_of::<Option<StoredVector>>())
        .ok_or_else(size_error)?;
    admit(reservation, bytes)
}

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
        let type_bytes = data_type.retained_bytes()?.checked_mul(4).ok_or_else(size_error)?;
        admit(&mut reservation, type_bytes)?;
        let physical = crate::to_field(name, data_type)?;
        let DataType::List(item) = physical.data_type() else {
            return Err(invalid(crate::errors::COLUMN_LIST, "Expected a list result field"));
        };
        let (item, child) = self.list_child(item, &mut reservation, memory)?;
        admit(&mut reservation, item.size().checked_mul(4).ok_or_else(size_error)?)?;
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
            physical.is_nullable() || array.null_count() != 0,
        ));
        let logical = crate::from_field(&field)?;
        batch.append_funded_column(
            Column::Arrow { array: Arc::new(array), field, logical: Some(logical) },
            reservation,
            memory,
        )
    }

    fn list_child(&self, item: &Arc<ArrowField>, reservation: &mut Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<(Arc<ArrowField>, ArrayRef)> {
        if self.pages.is_empty() {
            return Ok((Arc::clone(item), arrow_array::new_empty_array(item.data_type())));
        }
        let stable = |column: &Column| {
            matches!(column,
            Column::Arrow { field, logical: Some(ty), .. } if stable_read_layout(ty, field))
        };
        if self.span_count() == 1
            && let [page] = self.pages.as_slice()
            && let Some(column) = page.columns.first()
            && let Column::Arrow { array, field, .. } = column
            && stable(column)
        {
            let descriptors = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
            admit(reservation, descriptors.checked_mul(4).ok_or_else(size_error)?)?;
            let array = Arc::clone(
                FundedColumn::admit_transport(Arc::clone(array), Arc::clone(page.column_reservation(0)), None)?.array(),
            );
            return Ok((Arc::new(field.as_ref().clone().with_name(item.name())), array));
        }

        let (column, _inventory) = self.column(0, memory)?;
        let Column::Selected(selected) = column else {
            return Err(invalid(crate::errors::COLUMN_LIST, "Apply documents are Arrow structs"));
        };
        if self.pages.iter().all(|page| page.columns.first().is_some_and(|column| stable(column))) {
            match selected.uniform_fragment_vector(0..self.len(), memory) {
                Ok(Some(((array, field, _), charge))) => {
                    let field = Arc::new(field.as_ref().clone().with_name(item.name()));
                    return Ok((field, Arc::clone(FundedColumn::admit_transport(array, charge, None)?.array())));
                }
                Ok(None) => {}
                Err(error) if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) => {}
                Err(error) => return Err(error),
            }
        }
        let (array, field, charge) = selected.list_values(item.name(), memory)?;
        Ok((field, Arc::clone(FundedColumn::admit_transport(array, charge, None)?.array())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use rtdb_value::{logical::ScalarType, value::Value};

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
        assert!(Arc::ptr_eq(&first_rows.spans, &second_rows.spans));
        assert_eq!(first_rows.spans.spans.len(), 3);
        second.cells = second.cells.slice(1..4);
        drop(pages);
        let second = Column::Selected(second);
        let values = (0..3).map(|row| second.value(row).unwrap()).collect::<Vec<_>>();
        assert_eq!(values, [Value::I64(12), Value::Null, Value::I64(21)]);
        drop((first, first_charge, second, second_charge));
        assert_eq!(memory.used_bytes(), 0);
    }
}
