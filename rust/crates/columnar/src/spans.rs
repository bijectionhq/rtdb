use std::{mem::size_of, ops::Range, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field as ArrowField};
use {
    rtdb_storage_encoding::logical::LogicalType,
    rtdb_value::error::Result,
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};

use crate::batch::{Column, ColumnBatch, NullableSpanRuns, RowExpansion, SelectedColumn, SelectedRows, StoredVector};
use crate::charge_step::{single_span_charge, starts_span_run};
use crate::memory::sole_charge;
use crate::row_runs::RowRuns;
use crate::{BatchWork, invalid, size_error};

#[path = "spans_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spans_step;
use spans_step as step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod access;

#[derive(Clone)]
pub enum ColumnSpan<'a> {
    Null(usize),
    Source(&'a ColumnBatch, Range<usize>),
}

pub struct NullableSpans {
    /// The first row that each run takes from its source, or none for a run of nulls.
    runs: RowRuns<Option<usize>>,
    reservation: Arc<MemoryReservation>,
}

impl NullableSpans {
    pub(super) fn reservation(&self) -> &Arc<MemoryReservation> {
        &self.reservation
    }

    pub(super) fn position(&self, row: usize) -> (usize, usize) {
        access::span_position(&self.runs, row)
    }

    pub(super) fn contains(&self, run: usize, end: usize) -> bool {
        access::source_reaches(&self.runs, run, end)
    }

    pub(super) fn iter(&self, rows: Range<usize>) -> impl Iterator<Item = (usize, usize)> + '_ {
        let Range { start: from, end: to } = rows;
        (self.runs.at(from)..self.runs.count())
            .take_while(move |&run| step::visits_run(self.runs.start(run), to))
            .flat_map(move |run| {
                let source = *self.runs.item(run);
                let (start, end) = self.runs.part(run, from, to);
                (start..end).map(move |place| (run, step::source_row(source, place)))
            })
    }
}

impl NullableSpanRuns for NullableSpans {
    fn reservation(&self) -> &Arc<MemoryReservation> { self.reservation() }
    fn position(&self, row: usize) -> (usize, usize) { self.position(row) }
    fn contains(&self, run: usize, end: usize) -> bool { self.contains(run, end) }
    fn iter(&self, rows: Range<usize>) -> Box<dyn Iterator<Item = (usize, usize)> + '_> { Box::new(self.iter(rows)) }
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
        Column::Arrow { array, field, logical } if step::arrow_fits(rows.end, array.len()) => (array, field, logical, owner, rows),
        Column::Selected(selection) => {
            let ((array, field, logical, custody), rows) = selection.contiguous_source(rows)?;
            (array, field, logical, step::source_owner(custody.as_ref(), owner), rows)
        }
        _ => return None,
    };
    step::lendable(array.data_type() == &DataType::Null, ((array, field, logical, owner), rows))
}

pub fn lend_column_span(batch: &ColumnBatch, position: usize, rows: Range<usize>, memory: &Arc<MemoryBudget>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some(((array, field, logical, owner), rows)) = span_source(batch, position, rows) else {
        return Ok(None);
    };
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let bytes = single_span_charge(logical_bytes).ok_or_else(size_error)?;
    let reservation = memory.reserve(bytes)?;
    let sources = Arc::new(vec![Some((Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner))))]);
    Ok(Some((Column::Selected(SelectedColumn { sources, cells: SelectedRows::Span(rows) }), reservation)))
}

fn span_layout<'a>(
    spans: impl Iterator<Item = ColumnSpan<'a>>, position: usize,
) -> Option<(usize, usize, Option<&'a LogicalType>)> {
    let mut vectors = 0usize;
    let mut null_runs = 0usize;
    let mut in_null_run = false;
    let mut layout = None;
    for span in spans {
        let ColumnSpan::Source(batch, rows) = span else {
            null_runs += usize::from(starts_span_run(in_null_run, true));
            in_null_run = true;
            continue;
        };
        check_span(batch, position, rows, &mut layout)?;
        vectors += 1;
        in_null_run = false;
    }
    Some((step::run_count(vectors, null_runs), vectors, layout.and_then(|(_, logical)| logical.as_ref())))
}

fn check_span<'a>(batch: &'a ColumnBatch, position: usize, rows: Range<usize>,
    layout: &mut Option<(&'a Arc<ArrowField>, &'a Option<LogicalType>)>) -> Option<()> {
    let ((array, field, logical, _), _) = span_source(batch, position, rows)?;
    let same = *layout.get_or_insert((field, logical)) == (field, logical);
    step::compatible_layout(array.data_type() == field.data_type(), same).then_some(())
}

fn span_parts(span: ColumnSpan<'_>, position: usize) -> Result<(usize, Option<usize>, Option<StoredVector>)> {
    Ok(match span {
        ColumnSpan::Null(len) => (len, None, None),
        ColumnSpan::Source(batch, rows) => {
            let ((array, field, logical, owner), rows) = span_source(batch, position, rows)
                .ok_or_else(|| invalid(crate::errors::FRAGMENT_LAYOUT, "A source span changed while its column was lent"))?;
            let source = (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner)));
            (rows.len(), Some(rows.start), Some(source))
        }
    })
}

fn append_span(
    runs: &mut RowRuns<Option<usize>>, sources: &mut Vec<Option<StoredVector>>, span: ColumnSpan<'_>, position: usize,
) -> Result<()> {
    let (len, start, source) = span_parts(span, position)?;
    let after_null = step::last_run(runs.count()).is_some_and(|last| runs.item(last).is_none());
    let new_run = starts_span_run(after_null, start.is_none());
    let counted = if new_run { runs.push(len, start) } else { runs.lengthen(len) };
    if !counted { return Err(size_error()); }
    if new_run { sources.push(source); }
    Ok(())
}

pub fn lend_column_spans<'a>(
    spans: impl Iterator<Item = ColumnSpan<'a>> + Clone, position: usize, rows: usize, context: &dyn BatchWork,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some((count, vectors, logical)) = span_layout(spans.clone(), position) else { return Ok(None); };
    for row in 0..rows {
        context.check_cancelled_at(row)?;
    }

    let (charge, reservation) = reserve_runs(count, vectors, logical, context.memory())?;
    let mut runs: RowRuns<Option<usize>> = RowRuns::with_capacity(count);
    let mut sources = Vec::with_capacity(count);
    for span in spans {
        append_span(&mut runs, &mut sources, span, position)?;
    }
    let end = runs.rows();
    let expansion = RowExpansion::NullableSpans(Arc::new(NullableSpans { runs, reservation }));
    let cells = SelectedRows::Expanded { expansion, rows: 0..end, input: None };
    Ok(Some((Column::Selected(SelectedColumn { sources: Arc::new(sources), cells }), charge)))
}

fn reserve_runs(count: usize, vectors: usize, logical: Option<&LogicalType>, memory: &Arc<MemoryBudget>)
    -> Result<(Arc<MemoryReservation>, Arc<MemoryReservation>)> {
    let logical_bytes = logical.map_or(Ok(0), LogicalType::retained_bytes)?;
    let (run_bytes, total) = crate::charge_step::span_charges(
        count, vectors, RowRuns::<Option<usize>>::RUN_BYTES, size_of::<Option<StoredVector>>(), logical_bytes,
    ).ok_or_else(size_error)?;
    let mut charge = memory.reserve(total)?;
    let reservation = sole_charge(&mut charge)?.split_off(run_bytes)?;
    Ok((charge, reservation))
}
