use std::{mem::size_of, ops::Range, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field as ArrowField};
use {rtdb_value::{logical::LogicalType, error::Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use crate::batch::{Column, ColumnBatch, RowExpansion, SelectedColumn, SelectedRows, StoredVector};
use crate::memory::sole_charge;
use crate::{BatchWork, invalid, size_error};

#[derive(Clone)]
pub enum ColumnSpan<'a> {
    Null(usize),
    Source(&'a ColumnBatch, Range<usize>),
}

struct Run {
    end: usize,
    source_start: Option<usize>,
}

pub struct NullableSpans {
    runs: Vec<Run>,
    reservation: Arc<MemoryReservation>,
}

impl NullableSpans {
    pub(super) fn reservation(&self) -> &Arc<MemoryReservation> {
        &self.reservation
    }

    fn run_at(&self, row: usize) -> usize {
        self.runs.partition_point(|run| run.end <= row)
    }

    #[allow(clippy::indexing_slicing, reason = "A run comes from `run_at` or this list, so the run before it exists.")]
    fn start(&self, run: usize) -> usize {
        run.checked_sub(1).map_or(0, |previous| self.runs[previous].end)
    }

    #[allow(clippy::indexing_slicing, reason = "The runs cover every row of the column, and a row past them must not read as null.")]
    pub(super) fn position(&self, row: usize) -> (usize, usize) {
        let run = self.run_at(row);
        (run, self.runs[run].source_start.map_or(0, |start| start + (row - self.start(run))))
    }

    pub(super) fn contains(&self, run: usize, end: usize) -> bool {
        self.runs.get(run).is_some_and(|run| run.source_start.is_some() && end <= run.end)
    }

    pub(super) fn iter(&self, rows: Range<usize>) -> impl Iterator<Item = (usize, usize)> + '_ {
        let first = self.run_at(rows.start);
        self.runs.iter().skip(first).enumerate()
            .map(move |(index, run)| (first + index, run, self.start(first + index)))
            .take_while(move |&(_, _, start)| start < rows.end)
            .flat_map(move |(index, run, start)| {
                (rows.start.max(start)..rows.end.min(run.end))
                    .map(move |row| (index, run.source_start.map_or(0, |first| first + (row - start))))
            })
    }
}

pub(super) type SpanVector<'a> = (
    &'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>, &'a Arc<MemoryReservation>,
);

fn span_source(
    batch: &ColumnBatch, position: usize, rows: Range<usize>,
) -> Option<(SpanVector<'_>, Range<usize>)> {
    let column = batch.columns.get(position)?;
    let owner = batch.column_reservation(position);
    let (array, field, logical, owner, rows) = match column {
        Column::Arrow { array, field, logical } if rows.end <= array.len() => (array, field, logical, owner, rows),
        Column::Selected(selection) => {
            let ((array, field, logical, custody), rows) = selection.contiguous_source(rows)?;
            (array, field, logical, custody.as_ref().unwrap_or(owner), rows)
        }
        _ => return None,
    };
    (array.data_type() != &DataType::Null).then_some(((array, field, logical, owner), rows))
}

pub fn lend_column_span(batch: &ColumnBatch, position: usize, rows: Range<usize>, memory: &Arc<MemoryBudget>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some(((array, field, logical, owner), rows)) = span_source(batch, position, rows) else {
        return Ok(None);
    };
    let bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?
        .checked_add(512).ok_or_else(size_error)?;
    let reservation = memory.reserve(bytes)?;
    let sources = Arc::new(vec![Some((Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner))))]);
    Ok(Some((Column::Selected(SelectedColumn { sources, cells: SelectedRows::Span(rows) }), reservation)))
}

pub fn lend_column_spans<'a>(
    spans: impl Iterator<Item = ColumnSpan<'a>> + Clone, position: usize, rows: usize, context: &dyn BatchWork,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let mut vectors = 0usize;
    let mut null_runs = 0usize;
    let mut in_null_run = false;
    let mut layout = None;
    for span in spans.clone() {
        let ColumnSpan::Source(batch, rows) = span else {
            null_runs += usize::from(!in_null_run);
            in_null_run = true;
            continue;
        };
        let Some(((array, field, logical, _), _)) = span_source(batch, position, rows) else {
            return Ok(None);
        };
        if array.data_type() != field.data_type() || *layout.get_or_insert((field, logical)) != (field, logical) {
            return Ok(None);
        }
        vectors += 1;
        in_null_run = false;
    }
    for row in 0..rows {
        context.check_cancelled_at(row)?;
    }

    let count = vectors + null_runs;
    let logical_bytes = layout.and_then(|(_, logical)| logical.as_ref()).map_or(Ok(0), LogicalType::retained_bytes)?;
    let run_bytes = count.checked_mul(size_of::<Run>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let vector_bytes = count.checked_mul(size_of::<Option<StoredVector>>())
        .and_then(|bytes| bytes.checked_add(vectors.checked_mul(logical_bytes)?))
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let mut charge = context.memory().reserve(run_bytes.checked_add(vector_bytes).ok_or_else(size_error)?)?;
    let reservation = sole_charge(&mut charge)?.split_off(run_bytes)?;
    let mut runs: Vec<Run> = Vec::with_capacity(count);
    let mut sources = Vec::with_capacity(count);
    let mut end = 0;
    for span in spans {
        let (len, start, source) = match span {
            ColumnSpan::Null(len) => (len, None, None),
            ColumnSpan::Source(batch, rows) => {
                let ((array, field, logical, owner), rows) = span_source(batch, position, rows)
                    .ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "A source span changed while its column was lent"))?;
                let source = (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner)));
                (rows.len(), Some(rows.start), Some(source))
            }
        };
        end += len;
        if start.is_none() && let Some(run) = runs.last_mut() && run.source_start.is_none() {
            run.end = end;
            continue;
        }
        runs.push(Run { end, source_start: start });
        sources.push(source);
    }
    let expansion = RowExpansion::NullableSpans(Arc::new(NullableSpans { runs, reservation }));
    let cells = SelectedRows::Expanded { expansion, rows: 0..end, input: None };
    Ok(Some((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), charge)))
}
