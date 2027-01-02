#[path = "projection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;

pub(crate) use projection_step::within_batch;

use crate::{compact::{self, CompactField}, invalid, partition_step::PutWindow};
use std::{ops::Range, sync::Arc};

use arrow_array::{Array, StructArray, UnionArray, builder::{BinaryBuilder, FixedSizeBinaryBuilder}};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_columnar::from_field;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_persisted::live::{CompactCellRef, IndexBatch, LiveTable, LocatedRows};
use rtdb_plan::Field;
use rtdb_columnar::{ArrowVector, Column, ColumnBatch, SelectedColumn, SelectedRows, StoredVector, materialize_borrowed_uniform, materialize_cells, nested_layout, times};
use rtdb_fold_core::temporal::ResolvedRow;
use rtdb_schema_vocab::SystemColumn;
use rtdb_storage_encoding::time::{EventOp, EventPosition};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::logical::LogicalType};

fn size_error() -> Anomaly { invalid(rtdb_columnar::errors::COLUMN_SIZE, "Column page exceeds addressable memory") }

pub(crate) fn no_batch() -> Anomaly { invalid(rtdb_columnar::errors::COLUMN_GATHER, "A resolved row names no batch") }

/// The put leg each event batch stores a resolved row's cells in.
struct PutLeg<'a> {
    batch: &'a IndexBatch,
    put: &'a StructArray,
    custody: Option<Arc<MemoryReservation>>,
}

impl<'a> PutLeg<'a> {
    fn from_leg(batch: &'a IndexBatch, operations: &'a UnionArray, leg: i8) -> Result<Self> {
        let put = operations.child(leg).as_any().downcast_ref::<StructArray>()
            .ok_or_else(|| invalid(crate::errors::EVENT_SCHEMA, "Visible event is not a put struct"))?;
        Ok(Self { batch, put, custody: None })
    }

    fn child(&self, name: &str) -> Option<(&'a arrow_array::ArrayRef, &'a Arc<ArrowField>, Option<&'a LogicalType>)> {
        let fields = self.put.fields();
        let index = self.batch.put_types().get_index_of(name)
            .filter(|&i| fields.get(i).is_some_and(|field| field.name() == name))
            .or_else(|| fields.iter().position(|field| field.name() == name))?;
        Some((self.put.column(index), fields.get(index)?, self.batch.put_field_type(index)))
    }

    fn lend_child(
        &mut self,
        array: arrow_array::ArrayRef,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(arrow_array::ArrayRef, Arc<MemoryReservation>)> {
        let (array, owner) = self.batch.lend_column(array, "op", memory)?;
        if self.custody.is_none() {
            self.custody = Some(Arc::clone(&owner));
        }
        Ok((array, owner))
    }
}

enum PutSource<'a> {
    Arrow(PutLeg<'a>),
    Compact(&'a IndexBatch),
}

impl PutSource<'_> {
    fn len(&self) -> usize {
        match self { Self::Arrow(leg) => leg.put.len(), Self::Compact(batch) => batch.len() }
    }

    /// A compact batch already owns the reservation for its complete Arrow view.
    /// When a new array would exceed the query budget, lend from that view instead.
    fn use_reserved_view(&mut self) -> Result<()> {
        if let Self::Compact(batch) = self {
            let batch = *batch;
            let put = batch.view().put_document()?.filter(|put| projection_step::same_row_count(put.len(), batch.len()))
                .ok_or_else(|| invalid(crate::errors::EVENT_SCHEMA, "Compact batch lost its put layout"))?;
            *self = Self::Arrow(PutLeg { batch, put, custody: None });
        }
        Ok(())
    }
}

enum PutCells<'a> {
    Span(PutSource<'a>, Range<usize>),
    Picks { sources: Vec<PutSource<'a>>, cells: Arc<Vec<(usize, usize)>>, cells_verified: bool },
}

/// Gathers the scan's columns for rows that name their batch by its place in `sources`, in the order given.
pub fn gather(rows: &[ResolvedRow<(u32, u32)>], sources_in: &[Arc<IndexBatch>], columns: &[Field], memory: &Arc<MemoryBudget>,
    mut derived: impl FnMut(usize) -> Result<Option<Column>>) -> Result<ColumnBatch> {
    gather_with_funded_columns(rows, sources_in, columns, memory, |position| Ok(derived(position)?.map(|column| (column, None))))
}

enum BatchLegs<'a> {
    Compact { source: usize, len: usize },
    Arrow {
        batch: &'a IndexBatch,
        op: &'a UnionArray,
        first: Option<(i8, usize)>,
        others: Vec<(i8, usize)>,
    },
}
type FundedColumn = (Column, Option<Arc<MemoryReservation>>);

fn resolve_cell<'a>(
    batch: &mut BatchLegs<'a>, sources: &mut Vec<PutSource<'a>>, position: usize,
) -> Result<(usize, usize)> {
    let (batch, op, first, others) = match batch {
        BatchLegs::Compact { source, len } => {
            if !projection_step::within_batch(position, *len) {
                return Err(invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved event exceeds its batch"));
            }
            return Ok((*source, position));
        }
        BatchLegs::Arrow { batch, op, first, others } => (*batch, *op, first, others),
    };
    if !projection_step::within_batch(position, op.len()) {
        return Err(invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved event exceeds its batch"));
    }
    let leg = op.type_id(position);
    let source = match projection_step::cached_leg(first.as_slice(), leg)
        .or_else(|| projection_step::cached_leg(others, leg)) {
        Some(source) => source,
        None => {
            let source = sources.len();
            sources.push(PutSource::Arrow(PutLeg::from_leg(batch, op, leg)?));
            if first.is_none() { *first = Some((leg, source)); }
            else { others.push((leg, source)); }
            source
        }
    };
    let offset = op.value_offset(position);
    if !projection_step::within_put(offset, sources.get(source).map(PutSource::len)) {
        return Err(invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved put exceeds its document column"));
    }
    Ok((source, offset))
}

fn project<'a>(
    name: &str, rows: &[ResolvedRow<(u32, u32)>], sources_in: &'a [Arc<IndexBatch>],
    cells: &mut Option<PutCells<'a>>, memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    if let Some(column) = temporal_column(name, rows) { return Ok((column, None)); }
    if name == "_iid" { return iid_column(rows, sources_in, memory); }
    let resolved = match cells {
        Some(resolved) => resolved,
        None => cells.insert(resolve_sources(rows, sources_in)?),
    };
    stored(resolved, name, memory)
}

fn iid_span<'a>(rows: &[ResolvedRow<(u32, u32)>], batches: &'a [Arc<IndexBatch>]) -> Option<(&'a IndexBatch, Range<usize>)> {
    let (handle, start) = rows.first()?.source;
    let batch = batches.get(handle as usize)?;
    let start = start as usize;
    let end = projection_step::iid_end(batch.resident_view().is_none(), start, rows.len(), batch.len())?;
    rows.iter().zip(start..end).all(|(row, position)| projection_step::iid_at(row.source, handle, position))
        .then_some((batch.as_ref(), start..end))
}

fn iid_column(rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>], memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    // IIDs use event positions, which can differ from dense put offsets.
    if let Some((batch, span)) = iid_span(rows, batches) {
        let record = batch.arrow();
        let index = record.schema_ref().index_of("_iid").map_err(|error| invalid(crate::errors::EVENT_SCHEMA, error.to_string()))?;
        let array = record.column(index);
        if projection_step::reuse_iids(array.data_type() == &DataType::FixedSizeBinary(16), array.null_count()) {
            let whole = projection_step::whole_iids(span.start, span.end, array.len())
                .ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved event exceeds its IID column"))?;
            let headers = if whole { 0 } else { projection_step::header_bytes(array.get_array_memory_size(), array.get_buffer_memory_size()) };
            let field = Arc::new(ArrowField::new("_iid", DataType::FixedSizeBinary(16), false));
            let logical = from_field(&field)?;
            let bytes = projection_step::retained(headers, field.size(), logical.retained_bytes()?).ok_or_else(size_error)?;
            let sliced = if whole { Arc::clone(array) } else { array.slice(span.start, span.len()) };
            let (array, owner) = batch.lend_column(sliced, "_iid", memory)?;
            let charge = memory.reserve_with_backing(bytes, std::iter::once(owner))?;
            return Ok((Column::Arrow { array, field, logical: Some(logical) }, Some(charge)));
        }
    }
    let (column, charge) = history_vector("_iid", rows.len(), 16, false, memory, || {
        let mut values = FixedSizeBinaryBuilder::with_capacity(rows.len(), 16);
        for row in rows {
            let header = batches.get(row.source.0 as usize).ok_or_else(no_batch)?.header(row.source.1 as usize)?;
            values.append_value(header.iid.0).map_err(|error| invalid(rtdb_columnar::errors::COLUMN_GATHER, error.to_string()))?;
        }
        Ok(values.finish())
    })?;
    Ok((column, Some(charge)))
}

fn temporal_column(name: &str, rows: &[ResolvedRow<(u32, u32)>]) -> Option<Column> {
    Some(match name {
        "_valid_from" => times("_valid_from", rows.iter().map(|row| row.valid_time.lower()), false),
        "_valid_to" => times("_valid_to", rows.iter().map(|row| row.valid_time.upper()), true),
        "_system_from" => times("_system_from", rows.iter().map(|row| row.system_time.lower()), false),
        "_system_to" => times("_system_to", rows.iter().map(|row| row.system_time.upper()), true),
        _ => return None,
    })
}

fn fund_column(
    column: &Column, charge: Option<Arc<MemoryReservation>>, columns: usize, position: usize,
    lease: &mut MemoryReservation, appended: &mut Vec<Arc<MemoryReservation>>, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    use projection_step::Funding;
    match projection_step::funding(charge, !appended.is_empty()) {
        Funding::Begin(held) => {
            let trailing = projection_step::trailing(columns, position);
            lease.extend(projection_step::reserve_bytes(trailing, size_of::<Arc<MemoryReservation>>(), 0).ok_or_else(size_error)?)?;
            appended.reserve_exact(trailing);
            appended.push(held);
        }
        Funding::Attach(held) => appended.push(held),
        Funding::Extend => lease.extend(column.retained_bytes()?)?,
        Funding::Reserve => appended.push(memory.reserve(column.retained_bytes()?)?),
    }
    Ok(())
}

fn resolve_sources<'a>(
    rows: &[ResolvedRow<(u32, u32)>], sources_in: &'a [Arc<IndexBatch>],
) -> Result<PutCells<'a>> {
    resolve_locations(rows.len(), sources_in.len(), rows.iter().map(|row| Ok(row.source)), |handle| {
        sources_in.get(handle).map(Arc::as_ref)
    })
}

fn resolve_locations<'a>(
    len: usize, batch_count: usize, rows: impl Iterator<Item = Result<(u32, u32)>>,
    source: impl Fn(usize) -> Option<&'a IndexBatch>,
) -> Result<PutCells<'a>> {
    use projection_step::Placement;
    let capacity = len.min(batch_count);
    let mut sources = Vec::with_capacity(capacity);
    // Each batch's operation union, and the sources its put legs became, found once per batch rather than per row.
    let mut batches = Vec::with_capacity(capacity);
    let mut index = vec![None; batch_count];
    let mut span = 0..0;
    let mut picks = Vec::new();
    for row in rows {
        let (handle, position) = row?;
        let known = index.get_mut(handle as usize).ok_or_else(no_batch)?;
        let batch = match *known {
            None => {
                let batch = source(handle as usize).ok_or_else(no_batch)?;
                let slot = batches.len();
                batches.push(match batch.resident_view() {
                    Some(view) => BatchLegs::Arrow { batch, op: view.operations()?, first: None, others: Vec::new() },
                    None => {
                        let source = sources.len();
                        sources.push(PutSource::Compact(batch));
                        BatchLegs::Compact { source, len: batch.len() }
                    }
                });
                *known = Some(slot);
                slot
            }
            Some(batch) => batch,
        };
        let batch = batches.get_mut(batch).ok_or_else(no_batch)?;
        let (source, offset) = resolve_cell(batch, &mut sources, position as usize)?;
        // Dense union offsets can be contiguous even when the event positions are not.
        match projection_step::place_cell(picks.len(), span.start, span.end, source, offset).ok_or_else(size_error)? {
            Placement::Span(start, end) => span = start..end,
            Placement::Spill => {
                picks.reserve_exact(len);
                picks.extend(span.clone().map(|row| (0, row)));
                picks.push((source, offset));
            }
            Placement::Append => picks.push((source, offset)),
        }
    }
    if projection_step::lend_span(span.len(), picks.len(), len).ok_or_else(no_batch)? {
        return Ok(PutCells::Span(sources.pop().ok_or_else(no_batch)?, span));
    }
    Ok(PutCells::Picks { sources, cells: Arc::new(picks), cells_verified: true })
}

fn gather_columns(len: usize, columns: &[Field], memory: &Arc<MemoryBudget>,
    mut build: impl FnMut(usize, &Field) -> Result<FundedColumn>) -> Result<ColumnBatch> {
    let base = projection_step::reserve_bytes(columns.len(), size_of::<Column>(), 256).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(base)?;
    let mut output = Vec::with_capacity(columns.len());
    let mut appended = Vec::new();
    for (position, field) in columns.iter().enumerate() {
        let (column, charge) = build(position, field)?;
        let lease = Arc::get_mut(&mut reservation).ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_SIZE, "A column page's charge is shared"))?;
        fund_column(&column, charge, columns.len(), position, lease, &mut appended, memory)?;
        output.push(column);
    }
    Ok(ColumnBatch::from_funded_parts(output, len, reservation, appended))
}

pub fn gather_with_funded_columns(rows: &[ResolvedRow<(u32, u32)>], sources_in: &[Arc<IndexBatch>], columns: &[Field],
    memory: &Arc<MemoryBudget>,
    mut derived: impl FnMut(usize) -> Result<Option<(Column, Option<Arc<MemoryReservation>>)>>) -> Result<ColumnBatch> {
    let mut cells = None;
    let output = gather_columns(rows.len(), columns, memory, |position, field| {
        if let Some(derived) = derived(position)? { return Ok(derived); }
        project(&field.name, rows, sources_in, &mut cells, memory)
    })?;
    if cells.is_none() {
        // Header-only and fully reused projections still have to name visible puts.
        // Opening the operation union here would materialize every compact document.
        for row in rows {
            let batch = sources_in.get(row.source.0 as usize).ok_or_else(no_batch)?;
            let header = batch.header(row.source.1 as usize)
                .map_err(|_| invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved event exceeds its batch"))?;
            if header.op != EventOp::Put {
                return Err(invalid(crate::errors::EVENT_SCHEMA, "Visible event is not a put struct"));
            }
        }
    }
    Ok(output)
}

pub(crate) fn stored_only(columns: &[Field]) -> bool {
    columns.iter().all(|field| crate::visibility::stored_projection(SystemColumn::from_name(&field.name)))
}

/// Translate a visible event window through the dense union once. Its first
/// document offset can differ from its position in the event page.
pub(crate) fn gather_file_puts(
    batch: &IndexBatch, first: usize, count: usize, columns: &[Field], memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    if !projection_step::file_projection(first, count, batch.len(), batch.consecutive_operations()) || !stored_only(columns) {
        return Ok(None);
    }
    let op = batch.view().operations()?;
    let source = PutLeg::from_leg(batch, op, op.type_id(first))?;
    let start = op.value_offset(first);
    let end = projection_step::file_put_end(start, count, source.put.len())
        .ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved put exceeds its document column"))?;
    let mut cells = PutCells::Span(PutSource::Arrow(source), start..end);
    gather_columns(count, columns, memory, |_, field| stored(&mut cells, &field.name, memory)).map(Some)
}

fn live_cells<'a>(
    table: &'a LiveTable, order: &rtdb_fold_persisted::live::LivePutOrder,
) -> Result<PutCells<'a>> {
    let mut sources = Vec::with_capacity(order.inputs().len());
    for (slot, leg) in order.inputs() {
        let (_, batch) = table.relation().get(slot).ok_or_else(no_batch)?;
        sources.push(match leg {
            Some(leg) => PutSource::Arrow(PutLeg::from_leg(batch, batch.view().operations()?, leg)?),
            None => PutSource::Compact(batch),
        });
    }
    if sources.len() == 1 && let Some((0, span)) = rtdb_columnar::picks::run_of(order.positions()) {
        return Ok(PutCells::Span(sources.pop().ok_or_else(no_batch)?, span));
    }
    // LivePutOrder::put_order validated every `(source, offset)` against its leg/batch length.
    Ok(PutCells::Picks { sources, cells: Arc::clone(order.positions()), cells_verified: true })
}

fn pick_scratch(batches: usize, winners: usize) -> Result<usize> {
    let source_bytes = size_of::<Option<usize>>() + size_of::<BatchLegs<'_>>() + size_of::<PutSource<'_>>();
    let base = projection_step::reserve_bytes(batches, source_bytes, 0).ok_or_else(size_error)?;
    projection_step::reserve_bytes(winners, size_of::<(usize, usize)>(), base).ok_or_else(size_error)
}

/// The predicate has already selected admitted put positions in output order.
pub(crate) fn gather_matching_puts<'a>(
    count: usize, batches: usize, locations: impl Iterator<Item = Result<(u32, u32)>>,
    source: impl Fn(usize) -> Option<&'a IndexBatch>, columns: &[Field], memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let _scratch = memory.reserve(pick_scratch(batches, count)?)?;
    let mut cells = resolve_locations(count, batches, locations, source)?;
    gather_columns(count, columns, memory, |_, field| stored(&mut cells, &field.name, memory))
}

/// Whole leaves can reuse their cached order. For an admitted physical window
/// only the locations within that window are needed.
pub(crate) fn gather_live_puts(
    table: &LiveTable, rows: &LocatedRows, window: PutWindow, winners: usize,
    columns: &[Field], memory: &Arc<MemoryBudget>, check: impl Fn(usize) -> Result<()>,
) -> Result<Option<ColumnBatch>> {
    let relation = table.relation();
    if !projection_step::live_projection(relation.len(), winners, stored_only(columns)) {
        return Ok(None);
    }
    let bytes = pick_scratch(relation.len(), winners)?;
    let Some(_scratch) = memory.try_reserve(bytes) else { return Ok(None); };
    let headers = rows.headers();
    let source = |handle: usize| relation.get(handle).map(|(_, batch)| batch.as_ref());
    let mut cells = if let PutWindow::Rows(first) = window && (first != 0 || winners != headers.len()) {
        let locations = rows.locations().get(first..).and_then(|tail| tail.get(..winners)).ok_or_else(no_batch)?;
        let chosen = locations.iter().enumerate().map(|(i, &location)| check(i).map(|()| location));
        resolve_locations(winners, relation.len(), chosen, source)?
    } else if let Some(order) = rows.put_order(relation, winners, &check)? {
        live_cells(table, order)?
    } else {
        let mut previous = None;
        let locations = rows.locations().iter().zip(headers).enumerate().filter_map(|(at, (&location, header))| {
            if let Err(error) = check(at) { return Some(Err(error)); }
            let repeated = previous.replace(header.iid) == Some(header.iid);
            if !projection_step::keep_location(winners, headers.len(), repeated) { return None; }
            Some(Ok(location))
        });
        resolve_locations(winners, relation.len(), locations, source)?
    };
    gather_columns(winners, columns, memory, |_, field| stored(&mut cells, &field.name, memory)).map(Some)
}

fn stored_child(source: &PutLeg<'_>, name: &str) -> Option<ArrowVector> {
    let (array, field, logical) = source.child(name)?;
    Some((Arc::clone(array), Arc::clone(field), logical.cloned()))
}

fn slice_bytes(headers: usize, logical: Option<&LogicalType>) -> Result<usize> {
    let logical_bytes = logical.map_or(Ok(0), LogicalType::retained_bytes)?;
    projection_step::retained(headers, 0, logical_bytes).ok_or_else(size_error)
}

fn stored(cells: &mut PutCells<'_>, name: &str, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    match cells {
        PutCells::Span(source, rows) => {
            if let PutSource::Compact(batch) = source {
                match compact_rows(batch, rows.clone(), name, memory) {
                    Ok(Some(vector)) => return Ok(owned_column(vector)),
                    Ok(None) => return Ok(absent_column(rows.len(), name)),
                    Err(error) if error.is_memory_exhausted() => source.use_reserved_view()?,
                    Err(error) => return Err(error),
                }
            }
            let PutSource::Arrow(leg) = source else { return Err(no_batch()) };
            lend_rows(leg, rows, name, memory)
        }
        PutCells::Picks { sources, cells, cells_verified } => {
            match gather_picks(sources, cells, cells_verified, name, memory) {
                Err(error) if error.is_memory_exhausted() && sources.iter().any(|s| matches!(s, PutSource::Compact(_))) => {
                    for source in &mut *sources { source.use_reserved_view()?; }
                    gather_picks(sources, cells, cells_verified, name, memory)
                }
                result => result,
            }
        }
    }
}

fn absent_column(len: usize, name: &str) -> FundedColumn {
    (Column::Arrow {
        array: Arc::new(arrow_array::NullArray::new(len)), field: Arc::new(ArrowField::new(name, DataType::Null, true)),
        logical: Some(LogicalType::Null),
    }, None)
}

fn owned_column((array, field, logical, charge): StoredVector) -> FundedColumn {
    (Column::Arrow { array, field, logical }, charge)
}

fn compact_vector<'a>(
    field: Arc<ArrowField>, logical: &LogicalType, cells: impl ExactSizeIterator<Item = Result<CompactCellRef<'a>>>,
    memory: &Arc<MemoryBudget>,
) -> Result<StoredVector> {
    let built = compact::build(&field, cells, memory)?;
    let array = built.array();
    let headers = projection_step::header_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
    let bytes = projection_step::retained(headers, field.size(), logical.retained_bytes()?).ok_or_else(size_error)?;
    let charge = memory.reserve_with_backing(bytes, built.owners().iter().map(|owner| Arc::clone(owner.reservation())))?;
    Ok((Arc::clone(array), field, Some(logical.clone()), Some(charge)))
}

fn compact_rows(
    batch: &IndexBatch, rows: Range<usize>, name: &str, memory: &Arc<MemoryBudget>,
) -> Result<Option<StoredVector>> {
    let input = CompactField::bind(batch, name).ok_or_else(no_batch)?;
    let Some(logical) = input.logical() else { return Ok(None) };
    let field = Arc::new(rtdb_columnar::to_field(name, logical)?);
    compact_vector(field, logical, rows.map(|row| input.cell(row)), memory).map(Some)
}

/// Packed live runs often share one schema. Write only the winning rows, once, even
/// when they alternate between runs or return to an earlier offset for another version.
fn compact_picks(
    sources: &[PutSource<'_>], cells: &[(usize, usize)], name: &str, memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedColumn>> {
    let Some(first) = sources.iter().find_map(|source| match source {
        PutSource::Compact(batch) => Some(*batch), PutSource::Arrow(_) => None,
    }) else { return Ok(None) };
    let Some((index, _, logical)) = first.put_types().get_full(name) else { return Ok(None) };
    let field = Arc::new(rtdb_columnar::to_field(name, logical)?);
    if sources.iter().all(|source| matches!(source, PutSource::Compact(batch)
        if batch.put_types().get_index(index).is_some_and(|(key, ty)| projection_step::aligned_field(key == name, ty == logical))))
    {
        let values = cells.iter().map(|&(source, row)| {
            let Some(PutSource::Compact(batch)) = sources.get(source) else { return Err(no_batch()) };
            batch.compact_cell_at(row, index)
                .ok_or_else(|| invalid(crate::errors::EVENT_SCHEMA, "Compact put does not have its declared cell"))
        });
        return compact_vector(field, logical, values, memory).map(owned_column).map(Some);
    }
    let bytes = projection_step::reserve_bytes(sources.len(), size_of::<compact::Input<'_>>(), 0).ok_or_else(size_error)?;
    let Some(_scratch) = memory.try_reserve(bytes) else { return Ok(None) };
    let mut inputs = Vec::with_capacity(sources.len());
    for source in sources {
        inputs.push(match source {
            PutSource::Compact(batch) => {
                let input = CompactField::bind(batch, name).ok_or_else(no_batch)?;
                if input.logical() != Some(logical) { return Ok(None); }
                compact::Input::Compact(input)
            }
            PutSource::Arrow(leg) => {
                let Some((array, actual, ty)) = leg.child(name) else { return Ok(None) };
                if !projection_step::same_layout(ty == Some(logical), actual == &field, array.data_type() == field.data_type()) {
                    return Ok(None);
                }
                let Some(input) = compact::Input::arrow(array.as_ref())? else { return Ok(None) };
                input
            }
        });
    }
    let values = cells.iter().map(|&(source, row)| inputs.get(source).ok_or_else(no_batch)?.cell(row));
    compact_vector(field, logical, values, memory).map(owned_column).map(Some)
}

/// Fast path when every put source is an Arrow leg with a uniform column layout (or all absent):
/// borrows `&dyn Array` directly without cloning per-source `Arc`s or `LogicalType`s, and validates
/// `(source, row)` bounds at most once across all projected columns of the batch.
fn try_gather_borrowed_arrow_picks(
    sources: &[PutSource<'_>], cells: &[(usize, usize)], cells_verified: &mut bool, name: &str,
) -> Result<Option<Column>> {
    let Some(PutSource::Arrow(first_leg)) = sources.first() else { return Ok(None); };
    let first_child = first_leg.child(name);
    let Some((first_array, first_field, first_logical)) = first_child else {
        let all_absent = sources.iter().skip(1).all(|source| matches!(source, PutSource::Arrow(leg) if leg.child(name).is_none()));
        return Ok(all_absent.then(|| absent_column(cells.len(), name).0));
    };
    let mut arrays: Vec<&dyn Array> = Vec::with_capacity(sources.len());
    arrays.push(first_array.as_ref());
    let mut all_same_len = first_array.len() == first_leg.put.len();
    for source in sources.iter().skip(1) {
        let PutSource::Arrow(leg) = source else { return Ok(None); };
        let Some((array, field, logical)) = leg.child(name) else { return Ok(None); };
        if (!Arc::ptr_eq(field, first_field) && field != first_field) || logical != first_logical {
            return Ok(None);
        }
        all_same_len &= array.len() == leg.put.len();
        arrays.push(array.as_ref());
    }
    if !*cells_verified && all_same_len {
        let verified = cells.iter().all(|&(src, row)| sources.get(src).is_some_and(|s| row < s.len()));
        if verified {
            *cells_verified = true;
        }
    }
    materialize_borrowed_uniform(&arrays, first_field, first_logical, cells, *cells_verified && all_same_len)
}

fn gather_picks(
    sources: &mut [PutSource<'_>], cells: &Arc<Vec<(usize, usize)>>, cells_verified: &mut bool, name: &str, memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    if let Some(column) = compact_picks(sources, cells, name, memory)? { return Ok(column); }
    if let Some(column) = try_gather_borrowed_arrow_picks(sources, cells, cells_verified, name)? {
        return Ok((column, None));
    }
    let mut children = Vec::with_capacity(sources.len());
    for source in sources.iter() {
        children.push(match source {
            PutSource::Arrow(leg) => stored_child(leg, name).map(|(array, field, logical)| (array, field, logical, None)),
            PutSource::Compact(batch) => compact_rows(batch, 0..batch.len(), name, memory)?,
        });
    }
    if let Some(column) = materialize_cells(&children, cells, name)? {
        return Ok((column, None));
    }
    for (child, source) in children.iter_mut().zip(sources) {
        if let (Some((array, _, _, owner)), PutSource::Arrow(leg)) = (child, source) {
            let (wrapped, retained) = leg.lend_child(Arc::clone(array), memory)?;
            *array = wrapped;
            *owner = Some(retained);
        }
    }
    Ok((Column::Selected(SelectedColumn::new(children, Arc::clone(cells))), None))
}

fn lend_rows(source: &mut PutLeg<'_>, rows: &Range<usize>, name: &str, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let Some((array, field, logical)) = stored_child(source, name) else {
        return Ok(absent_column(rows.len(), name));
    };
    let whole = projection_step::whole_iids(rows.start, rows.end, array.len())
        .ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved put exceeds its child column"))?;
    // Fragment encoding needs the original parent range to skip unreferenced children.
    if nested_layout(field.data_type()) {
        let (array, owner) = source.lend_child(array, memory)?;
        let sources = Arc::new(vec![Some((array, field, logical, Some(owner)))]);
        return Ok((Column::Selected(SelectedColumn { sources, cells: SelectedRows::Span(rows.clone()) }), None));
    }
    let headers = if whole { 0 } else { projection_step::header_bytes(array.get_array_memory_size(), array.get_buffer_memory_size()) };
    let bytes = slice_bytes(headers, logical.as_ref())?;
    let sliced = if whole { array } else { array.slice(rows.start, rows.len()) };
    let (array, owner) = source.lend_child(sliced, memory)?;
    let charge = memory.reserve_with_backing(bytes, std::iter::once(owner))?;
    Ok((Column::Arrow { array, field, logical }, Some(charge)))
}

pub fn history_column(name: &str, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
    evidence: bool, memory: &Arc<MemoryBudget>) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let requested = matches!(SystemColumn::from_name(name), Some(SystemColumn::RangeEventPosition));
    if !projection_step::show_positions(requested, evidence) { return Ok(None); }
    let headers = rows.iter().map(|row| batches.get(row.source.0 as usize).ok_or_else(no_batch)?.header(row.source.1 as usize));
    let len = rows.len();
    let width = EventPosition::WIDTH as usize;
    history_vector(name, len, width + size_of::<i32>() + 1, true, memory, || {
        position_array(len, headers)
    }).map(Some)
}

fn position_array(
    len: usize, headers: impl Iterator<Item = Result<rtdb_storage_encoding::time::EventHeader>>,
) -> Result<arrow_array::BinaryArray> {
    let width = EventPosition::WIDTH as usize;
    let max_positions = projection_step::position_limit(width);
    let mut positions = BinaryBuilder::with_capacity(len, projection_step::position_capacity(len, max_positions) * width);
    let mut present = 0;
    for header in headers {
        if let Some(position) = header?.position {
            present = projection_step::append_position(present, max_positions).ok_or_else(||
                invalid(rtdb_columnar::errors::COLUMN_GATHER, "Event position bytes exceed binary offsets"))?;
            positions.append_value(position.to_bytes());
        } else {
            positions.append_null();
        }
    }
    Ok(positions.finish())
}

fn history_vector<A: Array + 'static>(name: &str, len: usize, cell_bytes: usize, nullable: bool,
    memory: &Arc<MemoryBudget>, build: impl FnOnce() -> Result<A>) -> Result<(Column, Arc<MemoryReservation>)> {
    let size_error = || invalid(rtdb_columnar::errors::COLUMN_SIZE, "History column exceeds addressable memory");
    let bound = projection_step::reserve_bytes(len, cell_bytes, 1024).ok_or_else(size_error)?;
    let mut charge = memory.reserve(bound)?;
    let array = Arc::new(build()?);
    let field = Arc::new(arrow_schema::Field::new(name, array.data_type().clone(), nullable));
    let logical = from_field(&field)?;
    let logical_bytes = logical.retained_bytes()?;
    let bytes = projection_step::retained(array.get_array_memory_size(), field.size(), logical_bytes).ok_or_else(size_error)?;
    let lease = Arc::get_mut(&mut charge).ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_SIZE, "A history column's charge is shared"))?;
    lease.settle_to(bytes)?;
    Ok((Column::Arrow { array, field, logical: Some(logical) }, charge))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ListArray, NullArray};
    use rtdb_columnar::{conform_column, relayout_output};
    use rtdb_storage_encoding::value::Value;

    #[test]
    fn only_a_single_owner_can_back_a_projection_directly() {
        let owners = [1, 2];
        assert_eq!(projection_step::sole_owner::<u8>(&[]), None);
        assert_eq!(projection_step::sole_owner(&[1]), Some(&1));
        assert_eq!(projection_step::sole_owner(&owners), None);
    }

    fn compact_field(batch: &IndexBatch, index: usize, name: &str) -> Field {
        Field { id: rtdb_plan::ColumnId(index as u32), name: name.into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: batch.put_types().get(name).cloned().unwrap_or(LogicalType::Null) }
    }

    fn resolved(source: (u32, u32)) -> ResolvedRow<(u32, u32)> {
        use rtdb_value::time::Interval;
        ResolvedRow { source, valid_time: Interval::ALL, system_time: Interval::ALL }
    }

    #[test]
    fn compact_spans_and_repeated_picks_match_the_full_put_decoder() {
        let storage = MemoryBudget::new(1 << 22);
        let memory = MemoryBudget::new(1 << 20);
        let sources = [compact::fixture(&storage), compact::fixture(&storage)];
        let fields = sources[0].put_types().keys().map(String::as_str).chain(["missing"])
            .enumerate().map(|(i, name)| compact_field(&sources[0], i, name)).collect::<Vec<_>>();
        let span = [(0, 0), (0, 1), (0, 2)].map(resolved);
        let picks = [(0, 2), (1, 0), (0, 1), (1, 0)].map(resolved);
        let dense = gather(&span, &sources, &fields, &memory, |_| Ok(None)).unwrap();
        let sparse = gather(&picks, &sources, &fields, &memory, |_| Ok(None)).unwrap();
        assert!(sources.iter().all(|batch| batch.resident_view().is_none()));
        assert!(gather(&[resolved((0, 3))], &sources, &fields, &memory, |_| Ok(None)).is_err());
        let document = sources[0].view().put_document().unwrap().unwrap();
        for (i, input) in document.columns().iter().enumerate() {
            let Column::Arrow { array, field, logical } = &dense.columns[i] else { panic!("Expected a dense column") };
            assert_eq!(field, &document.fields()[i]);
            assert_eq!(logical.as_ref(), sources[0].put_field_type(i));
            assert_eq!(array.to_data(), input.to_data(), "{}", field.name());
        }
        let mixed = gather(&picks, &sources, &fields, &memory, |_| Ok(None)).unwrap();
        assert!(sources[1].resident_view().is_none());
        let expected = (0..3).map(|i| sources[0].view().read_put_document(i).unwrap()).collect::<Vec<_>>();
        drop(sources);
        for (output, rows) in [(&dense, span.as_slice()), (&sparse, picks.as_slice()), (&mixed, picks.as_slice())] {
            assert_eq!(output.len, rows.len());
            for (at, row) in rows.iter().enumerate() {
                for (column, field) in output.columns.iter().zip(&fields) {
                    let value = expected[row.source.1 as usize].get(&field.name).unwrap_or(&Value::Null);
                    assert_eq!(&column.value(at).unwrap(), value, "{}", field.name);
                }
            }
        }
        drop((dense, sparse, mixed));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_mixed_gather_funds_only_the_selected_payloads_in_either_source_order() {
        let storage = MemoryBudget::new(1 << 22);
        let memory = MemoryBudget::new(20 << 10);
        let sources = [compact::fixture(&storage), compact::fixture(&storage)];
        let _ = sources[0].view();
        let fields = [compact_field(&sources[0], 0, "payload")];
        for picks in [[(0, 0), (1, 2)], [(1, 2), (0, 0)]] {
            let rows = picks.map(resolved);
            let output = gather(&rows, &sources, &fields, &memory, |_| Ok(None)).unwrap();
            assert!(sources[1].resident_view().is_none());
            assert!(matches!(&output.columns[0], Column::Arrow { .. }));
            for (at, (_, row)) in picks.into_iter().enumerate() {
                assert_eq!(output.columns[0].value(at).unwrap(), Value::Binary(vec![1 + row as u8; 8192]));
            }
            drop(output);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn narrow_compact_projection_owns_only_selected_bytes_and_can_lend_under_pressure() {
        let storage = MemoryBudget::new(1 << 22);
        let memory = MemoryBudget::new(4096);
        let sources = [compact::fixture(&storage)];
        let span = [(0, 0), (0, 1), (0, 2)].map(resolved);
        let query = |name| gather(&span, &sources, &[compact_field(&sources[0], 0, name)], &memory, |_| Ok(None)).unwrap();
        let narrow = query("text");
        assert!(sources[0].resident_view().is_none());
        assert_eq!(narrow.columns[0].value(0).unwrap(), Value::Utf8("café".into()));
        drop(narrow);
        assert_eq!(memory.used_bytes(), 0);

        let wide = query("payload");
        let document = sources[0].resident_view().unwrap().put_document().unwrap().unwrap();
        let input = document.column_by_name("payload").unwrap();
        assert!(matches!(&wide.columns[0], Column::Arrow { array, .. } if Arc::ptr_eq(array, input)));
        let warm = query("text");
        let input = document.column_by_name("text").unwrap();
        assert!(matches!(&warm.columns[0], Column::Arrow { array, .. } if Arc::ptr_eq(array, input)));
        drop((warm, wide));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_funded_gather_keeps_the_original_charge_through_replay() {
        let memory = MemoryBudget::new(1 << 20);
        let fields = ["_valid_from", "funded", "_system_to"].into_iter().enumerate().map(|(i, name)| Field {
            id: rtdb_plan::ColumnId(i as u32), name: name.into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Null,
        }).collect::<Vec<_>>();
        let owner = memory.reserve(8192).unwrap();
        let original = Arc::downgrade(&owner);
        let mut funded = Some((Column::Arrow {
            array: Arc::new(NullArray::new(0)), field: Arc::new(ArrowField::new("funded", DataType::Null, true)),
            logical: Some(LogicalType::Null),
        }, Some(owner)));
        let output = gather_with_funded_columns(&[], &[], &fields, &memory, |i| {
            Ok(if i == 1 { funded.take() } else { None })
        }).unwrap();

        assert_eq!(Arc::as_ptr(output.column_reservation(1)), original.as_ptr());
        assert_eq!(memory.used_bytes(), 8192 + 256 + 3 * size_of::<Column>() + 2 * size_of::<Arc<MemoryReservation>>()
            + output.columns[0].retained_bytes().unwrap() + output.columns[2].retained_bytes().unwrap());
        let replay = output.try_clone(&memory).unwrap();
        drop(output);
        assert_eq!(Arc::as_ptr(replay.column_reservation(1)), original.as_ptr());
        drop(replay);
        assert!(original.upgrade().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn stored_list_projection_lends_contiguous_rows_and_gathers_sparse_rows() {
        use arrow_array::Int64Array;
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_storage_encoding::id::Iid;
        use {rtdb_value::time::Interval, rtdb_storage_encoding::{logical::ScalarType, ordered::StructFields}};

        let memory = MemoryBudget::new(1 << 22);
        let logical = LogicalType::list(LogicalType::Scalar(ScalarType::I64));
        let field = Field {
            id: rtdb_plan::ColumnId(0),
            name: "items".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: logical.clone(),
        };
        let events: Vec<_> = (0..3).map(|number| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([number as u8; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([(
                field.name.clone(), Value::list(vec![Value::I64(number)]),
            )])),
            recency: None,
        }).collect();
        let declared = StructFields::from([(field.name.clone(), logical.clone())]);
        let source = IndexBatch::copy_events_with_put_schema(&events, &declared, &memory).unwrap();
        let ops = source.view().operations().unwrap();
        let put = ops.child(ops.type_id(0)).as_any().downcast_ref::<StructArray>().unwrap();
        let values = put.column(0).as_any().downcast_ref::<ListArray>().unwrap().values();
        let input = values.as_any().downcast_ref::<Int64Array>().unwrap().values();
        let arrow_field = rtdb_columnar::to_field(&field.name, &logical).unwrap();

        for selection in [[0, 1], [0, 2]] {
            let rows = selection.map(|row| ResolvedRow {
                source: (0, row),
                valid_time: Interval::ALL,
                system_time: Interval::ALL,
            });
            let owners = Arc::strong_count(put.column(0));
            let cells = resolve_sources(&rows, std::slice::from_ref(&source)).unwrap();
            let leg = match &cells {
                PutCells::Span(source, _) => source,
                PutCells::Picks { sources, .. } => &sources[0],
            };
            let PutSource::Arrow(leg) = leg else { panic!("Expected an Arrow put leg") };
            assert!(std::ptr::eq(leg.put, put));
            assert!(leg.custody.is_none());
            assert_eq!(Arc::strong_count(put.column(0)), owners);
            drop(cells);
            let batch = gather(&rows, std::slice::from_ref(&source), std::slice::from_ref(&field), &memory, |_| Ok(None)).unwrap();
            let column = &batch.columns[0];
            if selection == [0, 1] {
                let Column::Selected(selected) = column else { panic!("Expected a retained list range") };
                assert!(matches!(&selected.cells, SelectedRows::Span(rows) if *rows == (0..2)));
                let ((array, _, _), span) = selected.fragment_source(0..2).unwrap();
                assert_eq!(span, 0..2);
                let output = array.as_any().downcast_ref::<ListArray>().unwrap();
                let output_values = output.values().as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(output_values.values().as_ptr(), input.as_ptr());
            } else {
                let array = conform_column(column, &logical, &arrow_field).unwrap();
                assert!(array.as_any().downcast_ref::<ListArray>().is_some());
            }
            for (index, value) in selection.into_iter().enumerate() {
                assert_eq!(column.value(index).unwrap(), Value::list(vec![Value::I64(i64::from(value))]));
            }
        }
    }

    #[test]
    fn dense_put_offsets_lend_the_array_and_a_repeated_offset_preserves_the_prefix() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_storage_encoding::{id::Iid, logical::ScalarType, ordered::StructFields};
        use rtdb_value::time::Interval;

        let memory = MemoryBudget::new(1 << 22);
        let field = Field { id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
        let events = (0..4).map(|row| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([row; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(i64::from(row)))])),
        }).collect::<Vec<_>>();
        let schema = StructFields::from([("v".into(), field.data_type.clone())]);
        let source = IndexBatch::copy_events_with_put_schema(&events, &schema, &memory).unwrap();
        let child = source.view().put_document().unwrap().unwrap().column(0);
        let project = |selection: [u32; 4]| {
            let rows = selection.map(|row| ResolvedRow { source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL });
            gather(&rows, std::slice::from_ref(&source), std::slice::from_ref(&field), &memory, |_| Ok(None)).unwrap()
        };
        let complete = project([0, 1, 2, 3]);
        let repeated = project([1, 2, 2, 0]);
        assert!(matches!(&complete.columns[0], Column::Arrow { array, .. } if Arc::ptr_eq(array, child)));
        let inputs = [Arc::clone(&source), Arc::clone(&source)];
        let rows = [(0, 3), (1, 2), (0, 1)].map(|source| ResolvedRow {
            source, valid_time: Interval::ALL, system_time: Interval::ALL,
        });
        let mut picks = resolve_sources(&rows, &inputs).unwrap();
        let (copied, _) = stored(&mut picks, "v", &memory).unwrap();
        let PutCells::Picks { sources, .. } = &picks else { panic!("expected sparse rows") };
        assert_eq!(sources.len(), 2);
        assert!(sources.iter().all(|source| matches!(source, PutSource::Arrow(leg) if leg.custody.is_none())));
        drop(picks);
        drop(inputs);
        drop(source);
        for (i, value) in [3, 2, 1].into_iter().enumerate() {
            assert_eq!(copied.value(i).unwrap(), Value::I64(value));
        }
        for (i, value) in [1, 2, 2, 0].into_iter().enumerate() {
            assert_eq!(repeated.columns[0].value(i).unwrap(), Value::I64(value));
            assert_eq!(complete.columns[0].value(i).unwrap(), Value::I64(i as i64));
        }
        drop((complete, repeated, copied));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn header_only_scans_validate_puts_and_lend_event_positions_without_opening_documents() {
        use arrow_array::FixedSizeBinaryArray;
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_storage_encoding::{id::Iid, logical::ScalarType, ordered::StructFields};
        use rtdb_value::time::Interval;

        let memory = MemoryBudget::new(1 << 22);
        let field = Field { id: rtdb_plan::ColumnId(0), name: "_iid".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::FixedSizeBinary(16)) };
        let events = [0, 1, 2].map(|row| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([row; 16]),
            system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: if row == 0 { StoredOperation::Erase } else {
                StoredOperation::Put(StructFields::from([("v".into(), Value::I64(i64::from(row)))]))
            },
        });
        let schema = StructFields::from([("v".into(), LogicalType::Scalar(ScalarType::I64))]);
        let batches = [IndexBatch::copy_events_with_put_schema(&events, &schema, &memory).unwrap()];
        let at = |row| ResolvedRow { source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL };
        let rows = [at(1), at(2)];
        let budget = MemoryBudget::new(256);
        let count = gather(&rows, &batches, &[], &budget, |_| Ok(None)).unwrap();
        assert_eq!(count.len, 2);
        assert_eq!(budget.used_bytes(), 256);
        assert!(gather(&[at(0)], &batches, &[], &memory, |_| Ok(None)).is_err());
        assert!(gather(&[at(3)], &batches, &[], &memory, |_| Ok(None)).is_err());

        let project = |rows: &[_]| gather(rows, &batches, std::slice::from_ref(&field), &memory, |_| Ok(None)).unwrap();
        let dense = project(&rows);
        let sparse = project(&[at(2), at(1), at(2)]);
        let empty = project(&[]);
        let input = batches[0].arrow().column_by_name("_iid").unwrap().as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        let Column::Arrow { array, .. } = &dense.columns[0] else { panic!("Expected an IID array") };
        let output = array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        assert_eq!(output.value(0).as_ptr(), input.value(1).as_ptr());
        let Column::Arrow { array, .. } = &sparse.columns[0] else { panic!("Expected an IID array") };
        let output = array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        for (i, id) in [2, 1, 2].into_iter().enumerate() { assert_eq!(output.value(i), &[id; 16]); }
        assert!(matches!(&empty.columns[0], Column::Arrow { array, .. } if array.is_empty() && *array.data_type() == DataType::FixedSizeBinary(16)));
    }

    #[test]
    fn stored_nested_union_projection_keeps_arrow_for_sparse_rows() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_storage_encoding::id::Iid;
        use {rtdb_value::time::Interval, rtdb_storage_encoding::ordered::StructFields};

        let memory = MemoryBudget::new(1 << 22);
        let record = Value::Struct(StructFields::from([("a".into(), Value::I64(1))]));
        let list = Value::list(vec![Value::I64(2)]);
        let logical = LogicalType::from_legs([record.logical_type(), list.logical_type(), LogicalType::Null]);
        let field = Field {
            id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: logical.clone(),
        };
        let events = [record.clone(), Value::Null, list.clone()].into_iter().enumerate().map(|(row, value)| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([row as u8; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("v".into(), value)])),
        }).collect::<Vec<_>>();
        let put_types = StructFields::from([("v".into(), logical.clone())]);
        let page = IndexBatch::copy_events_with_put_schema(&events, &put_types, &memory).unwrap();
        let rows = [2, 0].map(|row| ResolvedRow { source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL });

        let batch = gather(&rows, &[page], &[field], &memory, |_| Ok(None)).unwrap();

        let Column::Arrow { array, .. } = &batch.columns[0] else { panic!("Expected a projected Arrow union"); };
        let arrow_field = rtdb_columnar::to_field("v", &logical).unwrap();
        let retained = conform_column(&batch.columns[0], &logical, &arrow_field).unwrap();
        assert!(Arc::ptr_eq(array, &retained));
        assert_eq!(rtdb_columnar::read_value(&arrow_field, retained.as_ref(), 0).unwrap(), list);
        assert_eq!(rtdb_columnar::read_value(&arrow_field, retained.as_ref(), 1).unwrap(), record);
    }

    #[test]
    fn a_projection_absent_from_every_page_is_an_arrow_null_array() {
        let memory = MemoryBudget::new(1 << 20);
        let mut cells = PutCells::Picks { sources: Vec::new(), cells: Arc::new(vec![(0, 0), (0, 1)]), cells_verified: false };
        let (column, charge) = stored(&mut cells, "missing", &memory).unwrap();
        assert!(charge.is_none());
        assert!(matches!(&column, Column::Arrow { array, .. } if array.data_type() == &DataType::Null && array.len() == 2));
        assert_eq!(column.value(0).unwrap(), Value::Null);
    }

    #[test]
    fn a_mixed_struct_selection_preserves_source_values_and_aligns_arrow_output() {
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_storage_encoding::id::Iid;
        use {rtdb_value::time::Interval, rtdb_storage_encoding::ordered::StructFields};

        let memory = MemoryBudget::new(1 << 22);
        let a = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
        let b = Value::Struct(StructFields::from([("b".into(), Value::Bool(true))]));
        let source = |id, value: Option<Value>| {
            let fields: StructFields<Value> = value.into_iter().map(|value| ("v".into(), value)).collect();
            let schema = fields.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(fields), recency: None };
            IndexBatch::copy_events_with_put_schema(&[event], &schema, &memory).unwrap()
        };
        let sources = [source(0, Some(a.clone())), source(1, Some(b.clone())), source(2, None)];
        let logical = a.logical_type().join(&b.logical_type()).maybe();
        let field = Field { id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: logical.clone() };
        let rows = [1, 2, 0, 1].map(|source| ResolvedRow { source: (source, 0), valid_time: Interval::ALL, system_time: Interval::ALL });
        let page = gather(&rows, &sources, &[field], &memory, |_| Ok(None)).unwrap();
        let Column::Selected(selected) = &page.columns[0] else { panic!("Expected source vectors with selected positions"); };
        assert_eq!(selected.null_test(true).unwrap(), [Some(false), Some(true), Some(false), Some(false)]);
        assert_eq!(page.columns[0].value(0).unwrap(), b);
        assert_eq!(page.columns[0].value(1).unwrap(), Value::Null);
        assert_eq!(page.columns[0].bound(1).unwrap(), std::mem::size_of::<Value>());
        assert_eq!(page.columns[0].value(2).unwrap(), a);
        let page = page.select(&[true, true, true, false], &memory).unwrap();
        drop(sources);

        let arrow = rtdb_columnar::to_field("v", &logical).unwrap();
        let (result, _scratch) = relayout_output(&page.columns[0], &logical, &arrow, &memory).unwrap().unwrap();

        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(structs.column_names(), ["a", "b"]);
        assert_eq!(structs.len(), 3);
        assert!(structs.is_null(1));
        assert_eq!(structs.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().iter().collect::<Vec<_>>(), [None, None, Some(7)]);
        assert_eq!(structs.column(1).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap().iter().collect::<Vec<_>>(), [Some(true), None, None]);
    }
}
