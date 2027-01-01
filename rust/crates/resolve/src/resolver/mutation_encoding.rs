use std::sync::Arc;

use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_schema::DataType;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{live::TransactionBuffer, snapshot::Snapshot};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_columnar::documents::{plain_scalar_field, stored_page};
use rtdb_tx_contract::errors::overflow;
use rtdb_storage_encoding::id::RowIids;
use rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::Iid};
use {rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, logical::{LogicalType, ScalarType, TimeUnit}, ordered::StructFields, value::Value}};

use super::{interval, time_value};
#[path = "mutation_encoding_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mutation_encoding_w50_step;

#[path = "mutation_encoding_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mutation_encoding_step;
use mutation_encoding_step as step;

/// Stages a SQL put's output in `table`, each row keyed as `rows` keys it (SHARD-v1 §7). An update's put names, in
/// `read_at`, the column holding the iid each row was read at: one moving a row of a table placed by a column to another
/// place deletes it at the iid it was read at first ([`stage_moves`]).
pub(super) fn stage_put(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, rows: &RowIids, page: &FundedBatch, read_at: Option<usize>,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    if !buffer.primary_key(table).is_empty() {
        return stage_keyed_put(buffer, table, rows, page.as_record_batch(), read_at);
    }
    let page = with_put_iids_funded(page, rows, memory)?;
    if rows.locality_column().is_some() && let Some(read_at) = read_at {
        stage_moves(buffer, table, page.as_record_batch(), read_at)?;
    }
    stage_put_with_iids(buffer, table, &page, memory)
}

fn keyed_cells(documents: &dyn Array, row: usize, extra: usize) -> Result<StructFields<Value>> {
    let (document, offset) = mutation_document(documents, row).ok_or_else(no_document)?;
    let mut cells = StructFields::with_capacity(document.num_columns().saturating_add(extra));
    for (field, array) in document.fields().iter().zip(document.columns()) {
        let value = rtdb_columnar::read_value_as(&rtdb_columnar::from_field(field)?, field, array.as_ref(), offset)?;
        cells.insert(field.name().clone(), value);
    }
    Ok(cells)
}

fn keyed_iid(rows: &RowIids, table: &TableRef, id: &rtdb_storage_encoding::id::EntityId, cells: &StructFields<Value>, update: bool) -> Result<Iid> {
    if mutation_encoding_w50_step::refuse_id(update, cells.contains_key("_id")) {
        return Err(Anomaly::invalid_entity_id("INSERT cannot supply a derived primary key"));
    }
    let locality = rows.locality_column().map(|name| super::transaction_writes::locality_value(
        table, name, cells.get(name).cloned(),
    )).transpose()?;
    rows.of(id, locality.as_ref()).ok_or_else(|| Anomaly::invalid_entity_id("Missing key locality"))
}

fn install_derived_id(cells: &mut StructFields<Value>, id: rtdb_storage_encoding::id::EntityId) {
    use rtdb_storage_encoding::id::EntityId;
    let value = match id {
        EntityId::String(text) => Value::Utf8(text),
        EntityId::Keyword(keyword) => Value::Keyword(keyword),
        EntityId::Binary(bytes) => Value::Binary(bytes),
        EntityId::Integer(number) => Value::I64(number),
        EntityId::Uuid(uuid) => Value::Uuid(uuid),
    };
    if let Some(slot) = cells.get_mut("_id") {
        *slot = value;
    } else {
        cells.insert("_id".into(), value);
    }
}

/// Materialize the derived ID before indexing or exposing the private write.
fn stage_keyed_put(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, rows: &RowIids, batch: &RecordBatch, read_at: Option<usize>,
) -> Result<()> {
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    let previous = read_at.map(|at| OutputColumn::new(batch.schema_ref().field(at), batch.column(at).as_ref())).transpose()?;
    let documents = batch.column_by_name("doc").ok_or_else(no_document)?;
    let system_from = buffer.tx_key().system_time;
    let extra = usize::from(previous.is_none());
    for row in 0..batch.num_rows() {
        let mut cells = keyed_cells(documents.as_ref(), row, extra)?;
        let id = rtdb_format_keys::ordered_index_key::primary_key(buffer.primary_key(table), &cells)?;
        let iid = keyed_iid(rows, table, &id, &cells, previous.is_some())?;
        let valid_time = interval(from.time(row, system_from)?, to.time(row, Timestamp::MAX)?)?;
        let event = |iid, operation| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from, valid_time, operation, recency: None,
        };
        let prior = previous.as_ref().map(|column| column.iid(row)).transpose()?;
        if let Some(prior) = step::moved_from(prior, prior == Some(iid)) {
            buffer.append_to(table, event(prior, StoredOperation::DELETE))?;
        }
        install_derived_id(&mut cells, id);
        buffer.append_to(table, event(iid, StoredOperation::Put(cells)))?;
    }
    Ok(())
}

/// Deletes, over the valid time its put covers, each row an update's put moves: one whose iid, keyed by the locality
/// value the update assigned it (`_iid`), is not the iid it was read at (column `read_at`). A row of a table placed by a
/// column is keyed by its locality value as well as its `_id` (SHARD-v1 §7), so the moved row is a put at its new place
/// and a delete at its old one, and the update leaves one row. A put that moves nothing stages no delete.
fn stage_moves(buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, batch: &RecordBatch, read_at: usize) -> Result<()> {
    let previous = OutputColumn::new(batch.schema_ref().field(read_at), batch.column(read_at).as_ref())?;
    let iids = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    let system_from = buffer.tx_key().system_time;
    for row in 0..batch.num_rows() {
        let iid = previous.iid(row)?;
        if iid == iids.iid(row)? { continue; }
        let valid_time = interval(from.time(row, system_from)?, to.time(row, Timestamp::MAX)?)?;
        buffer.append_to(table, StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from, valid_time,
            operation: StoredOperation::DELETE, recency: None,
        })?;
    }
    Ok(())
}

/// The puts of the pages of one argument table, which have one layout and no null document.
pub(in crate::resolver) fn encode_argument_put(
    first: FundedBatch, rest: Vec<FundedBatch>, iids: &RowIids,
    system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let first = {
        let derived = with_put_iids_funded(&first, iids, memory)?;
        drop(first);
        derived
    };
    let rest = rest.into_iter()
        .map(|page| with_put_iids_funded(&page, iids, memory)).collect::<Result<Vec<_>>>()?;
    let pages = std::iter::once(first.as_record_batch()).chain(rest.iter().map(FundedBatch::as_record_batch)).collect::<Vec<_>>();
    buffered_put_batch(&pages, system_time, memory)
}

fn stage_put_with_iids(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, page: &FundedBatch, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let batch = page.as_record_batch();
    if batch.num_rows() == 0 { return Ok(()); }
    let system_time = buffer.tx_key().system_time;
    if let Some(put) = mutation_put_batch(page, system_time, memory)? { return buffer.append_batch(table, put); }

    stage_mixed_page(buffer, table, batch, system_time, memory)
}

fn stage_mixed_page(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, batch: &RecordBatch,
    system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let iids = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    let documents = batch.column_by_name("doc")
        .ok_or_else(|| Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Put mutation has no document column"))?;
    let read_header = |row| Ok(EventHeader {
        position: None,
        commit_position: 0,
        iid: iids.iid(row)?, system_from: system_time,
        valid_time: interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)?, op: EventOp::Put,
    });
    if matches!(documents.data_type(), DataType::Union(..))
        && let Some((put, declarations)) = mutation_layout_batch(documents.as_ref(), &read_header, memory)? {
        return buffer.append_assembled_put_batch(table, put, &declarations);
    }
    stage_document_runs(buffer, table, documents.as_ref(), batch.num_rows(), &read_header, memory)
}

fn gathered_run(
    documents: &dyn Array, document: &arrow_array::StructArray, start: usize, end: usize,
    read_header: &impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(FundedBatch, usize)>> {
    let next = if step::single_document(start, end) {
        alternating_document_run(documents, start, document)
    } else { end };
    if !step::gather_run(start, next) { return Ok(None); }
    Ok(mutation_run_batch(documents, document, start..next, read_header, memory)?.map(|batch| (batch, next)))
}

fn stage_document_runs(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, documents: &dyn Array, rows: usize,
    read_header: &impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let mut start = 0;
    while start < rows {
        let Some((document, _)) = mutation_document(documents, start) else {
            read_header(start)?;
            return Err(no_document());
        };
        let end = mutation_document_run(documents, start, document);
        if let Some((batch, next)) = gathered_run(documents, document, start, end, read_header, memory)? {
            buffer.append_batch(table, batch)?;
            start = next;
            continue;
        }
        stage_document_rows(buffer, table, documents, start..end, read_header, memory)?;
        start = end;
    }
    Ok(())
}

fn stage_document_rows(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, documents: &dyn Array, rows: std::ops::Range<usize>,
    read_header: &impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    for row in rows {
        let header = read_header(row)?;
        let (document, index) = mutation_document(documents, row).ok_or_else(no_document)?;
        let content = stored_page(&document.slice(index, 1), memory)?;
        let batch = rtdb_format::batch::funded_put_batch(Arc::new(content), &[header], memory)?;
        buffer.append_batch(table, batch)?;
    }
    Ok(())
}

pub(in crate::resolver) fn scalar_mutation_put_field(field: &arrow_schema::Field) -> bool {
    step::scalar_field(plain_scalar_field(field), matches!(field.data_type(), DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64))
}

fn mutation_put_headers(batch: &RecordBatch, system_time: Timestamp) -> Result<impl Iterator<Item = Result<EventHeader>> + '_> {
    let iid = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    Ok((0..batch.num_rows()).map(move |row| {
        Ok(EventHeader { position: None,
            commit_position: 0,
            iid: iid.iid(row)?, system_from: system_time,
            valid_time: interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)?, op: EventOp::Put,
        })
    }))
}

/// The headers of all rows of `pages`, with the grant for them and for the fields of `content`. `None` where one is refused:
/// the row path orders that error against the admission of earlier documents.
fn page_headers(
    pages: &[&RecordBatch], content: &arrow_array::StructArray, system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Vec<EventHeader>, Arc<rtdb_budget::memory::MemoryReservation>)>> {
    let rows = pages.iter().try_fold(0usize, |rows, page| step::total_rows(rows, page.num_rows()).ok_or_else(overflow))?;
    let bound = content.fields().iter().try_fold(4096usize, |bytes, field| {
        step::copy_charge(bytes, field.size()).ok_or_else(overflow)
    })?.checked_add(rtdb_fold_persisted::live::IndexBatch::header_bytes(rows)?).ok_or_else(overflow)?;
    let grant = memory.reserve(bound)?;
    let mut headers = Vec::with_capacity(rows);
    for page in pages {
        for header in mutation_put_headers(page, system_time)? {
            let Ok(header) = header else { return Ok(None); };
            headers.push(header);
        }
    }
    Ok(Some((headers, grant)))
}

/// The puts of a page whose documents are one record column. `None` leaves the page to the row path, which refuses it: a
/// document is null or a header is wrong. Each other page of records is taken here, whatever its columns hold.
fn mutation_put_batch(page: &FundedBatch, system_time: Timestamp, memory: &Arc<MemoryBudget>) -> Result<Option<FundedBatch>> {
    let batch = page.as_record_batch();
    let Some(content) = batch.column_by_name("doc").and_then(|documents| documents.as_struct_opt()) else { return Ok(None); };
    if !step::whole_page(content.len(), content.null_count()) { return Ok(None); }
    let Some((headers, _scratch)) = page_headers(&[batch], content, system_time, memory)? else { return Ok(None); };
    rtdb_format::batch::funded_put_batch(Arc::new(stored_page(content, memory)?), &headers, memory).map(Some)
}

fn nonnull_documents(documents: Option<&arrow_array::StructArray>) -> Result<&arrow_array::StructArray> {
    documents.filter(|documents| documents.null_count() == 0).ok_or_else(no_document)
}

/// [`mutation_put_batch`] of all rows of `pages`, copied so that the pages can go.
fn buffered_put_batch(pages: &[&RecordBatch], system_time: Timestamp, memory: &Arc<MemoryBudget>) -> Result<Option<FundedBatch>> {
    let documents = pages.iter().map(|page| {
        let documents = page.column_by_name("doc").and_then(|documents| documents.as_struct_opt());
        nonnull_documents(documents)
    }).collect::<Result<Vec<_>>>()?;
    let Some(&content) = documents.first() else { return Ok(None); };
    let Some((headers, _scratch)) = page_headers(pages, content, system_time, memory)? else { return Ok(None); };
    if headers.is_empty() { return Ok(None); }
    let source_list_bytes = pages.len().checked_mul(2 * std::mem::size_of::<&dyn Array>()).ok_or_else(overflow)?;
    let copy_bound = documents.iter().flat_map(|document| document.columns()).try_fold(
        step::header_charge(headers.len())
            .and_then(|bytes| bytes.checked_add(source_list_bytes)).ok_or_else(overflow)?,
        |bytes, array| step::copy_charge(bytes, array.get_array_memory_size()).ok_or_else(overflow),
    )?;
    let _copy = memory.reserve(copy_bound)?;
    copy_put_documents(&documents, &headers, memory)
}

fn copy_put_documents(
    documents: &[&arrow_array::StructArray], headers: &[EventHeader], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let mut cells = Vec::with_capacity(headers.len());
    for (source, document) in documents.iter().enumerate() {
        cells.extend((0..document.len()).map(|row| Some((source, row))));
    }
    let sources = documents.iter().map(|&document| document as &dyn Array).collect::<Vec<_>>();
    let copied = rtdb_columnar::copy_nullable_cells(&sources, &cells)?;
    let content = copied.as_struct_opt().ok_or_else(no_document)?;
    rtdb_format::batch::owned_put_batch(Arc::new(stored_page(content, memory)?), headers, None, memory).map(Some)
}

fn no_document() -> Anomaly { Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Put mutation has no document") }

pub(super) fn mutation_document(array: &dyn Array, row: usize) -> Option<(&arrow_array::StructArray, usize)> {
    if let Some(document) = array.as_struct_opt() {
        return document.is_valid(row).then_some((document, row));
    }
    let union = array.as_any().downcast_ref::<arrow_array::UnionArray>()?;
    mutation_document(union.child(union.type_id(row)).as_ref(), union.value_offset(row))
}

fn mutation_document_run(array: &dyn Array, start: usize, document: &arrow_array::StructArray) -> usize {
    (start + 1..array.len()).find(|&row| {
        !mutation_document(array, row).is_some_and(|(next, _)| std::ptr::eq(next, document))
    }).unwrap_or(array.len())
}

fn alternating_document_run(array: &dyn Array, start: usize, document: &arrow_array::StructArray) -> usize {
    for row in start..array.len() {
        let Some((source, _)) = mutation_document(array, row) else { return row; };
        let same_fields = source.fields() == document.fields();
        let repeats = step::lookahead(row, array.len(), same_fields)
            .and_then(|next| mutation_document(array, next))
            .is_some_and(|(next, _)| std::ptr::eq(next, source));
        if !step::same_layout_run(same_fields, repeats) { return row; }
    }
    array.len()
}

struct MutationPut<'a> {
    document: &'a arrow_array::StructArray,
    row: usize,
    header: EventHeader,
}

impl rtdb_format::event::EncodedEvent for MutationPut<'_> {
    fn header(&self) -> EventHeader { self.header }
    fn recency(&self) -> Option<Timestamp> { None }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        self.document.fields().iter().all(|field| fields.contains_key(field.name()))
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let Some((index, field)) = self.document.fields().find(name) else {
            return Ok(std::borrow::Cow::Owned(match ty { LogicalType::Nothing => Value::Undefined, _ => Value::Null }));
        };
        let value = match rtdb_columnar::from_field(field)? {
            LogicalType::Nothing => Value::Undefined,
            stored => rtdb_columnar::read_value_as(&stored, field, self.document.column(index).as_ref(), self.row)?,
        };
        Ok(std::borrow::Cow::Owned(value))
    }
    fn put_column(&self, name: &str) -> Option<rtdb_format::event::PutColumn<'_>> {
        use rtdb_format::event::PutColumn;
        Some(match self.document.fields().find(name) {
            Some((index, field)) => PutColumn::Stored(field, self.document.column(index).as_ref(), self.row),
            None => PutColumn::Absent,
        })
    }
}

fn needs_layout_groups(input: &dyn Array) -> bool {
    let Some((first, _)) = mutation_document(input, 0) else { return false; };
    !(1..input.len()).all(|row| mutation_document(input, row).is_some_and(|(source, _)| source.fields() == first.fields()))
}

fn declaration_bytes(fields: &arrow_schema::Fields) -> Result<usize> {
    fields.iter().try_fold(0usize, |bytes, field| {
        step::declaration_charge(bytes, field.size()).ok_or_else(overflow)
    })
}

fn merge_observed(previous: Option<StructFields<LogicalType>>, fields: StructFields<LogicalType>) -> StructFields<LogicalType> {
    match previous {
        Some(previous) => rtdb_schema_vocab::relation_types::merge_column_types(&previous, &fields),
        None => fields,
    }
}

fn store_layout(
    rows: &[(&arrow_array::StructArray, usize)], memory: &Arc<MemoryBudget>,
    charges: &mut Vec<Arc<rtdb_budget::memory::MemoryReservation>>,
) -> Result<arrow_array::StructArray> {
    let (content, charge) = gather_documents(rows, memory)?;
    charges.push(charge);
    let content = stored_page(content.as_struct_opt().ok_or_else(no_document)?, memory)?;
    charges.push(memory.reserve(declaration_bytes(content.fields())?)?);
    Ok(content)
}

fn mutation_layout_batch(
    input: &dyn Array, read_header: impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(FundedBatch, StructFields<LogicalType>)>> {
    if !needs_layout_groups(input) { return Ok(None); }

    let bound = step::layout_charge(input.len()).ok_or_else(overflow)?;
    let _scratch = memory.reserve(bound)?;
    let Some((headers, layouts, places)) = group_layouts(input, read_header)? else { return Ok(None); };
    let mut charges = Vec::new();
    let mut declared = StructFields::<LogicalType>::new();
    let mut observed: Option<StructFields<LogicalType>> = None;
    let mut stored = Vec::with_capacity(layouts.len());
    for rows in &layouts {
        let content = store_layout(rows, memory, &mut charges)?;
        let fields = declare_fields(content.fields(), &mut declared)?;
        observed = Some(merge_observed(observed, fields));
        stored.push(content);
    }
    let puts = headers.into_iter().zip(places).map(|(header, (layout, row))| {
        stored.get(layout).map(|document| MutationPut { document, row, header }).ok_or_else(no_document)
    }).collect::<Result<Vec<_>>>()?;
    let batch = rtdb_format::batch::owned_event_batch(&puts, observed, true, memory)?;
    Ok(Some((batch, declared)))
}

type Layouts<'a> = Vec<Vec<(&'a arrow_array::StructArray, usize)>>;

fn group_layouts(
    input: &dyn Array, read_header: impl Fn(usize) -> Result<EventHeader>,
) -> Result<Option<(Vec<EventHeader>, Layouts<'_>, Vec<(usize, usize)>)>> {
    let mut headers = Vec::with_capacity(input.len());
    // The rows of each layout, in the order in which the layouts come, and where each row went.
    let mut layouts: Vec<Vec<(&arrow_array::StructArray, usize)>> = Vec::new();
    let mut known = std::collections::BTreeMap::new();
    let mut places = Vec::with_capacity(input.len());
    for position in 0..input.len() {
        let Some((document, row)) = mutation_document(input, position) else { return Ok(None); };
        headers.push(read_header(position)?);
        let layout = *known.entry(document.fields()).or_insert(layouts.len());
        if layout == layouts.len() { layouts.push(Vec::new()); }
        let rows = layouts.get_mut(layout).ok_or_else(no_document)?;
        places.push((layout, rows.len()));
        rows.push((document, row));
    }
    Ok(Some((headers, layouts, places)))
}

fn declare_fields(fields: &arrow_schema::Fields, declared: &mut StructFields<LogicalType>) -> Result<StructFields<LogicalType>> {
    let fields = fields.iter().map(|field| {
        Ok((field.name().clone(), rtdb_columnar::from_field(field)?))
    }).collect::<Result<StructFields<_>>>()?;
    for (name, ty) in fields.iter() {
        let ty = declared.get(name).map_or_else(|| ty.clone(), |old| old.join(ty));
        declared.insert(name.clone(), ty);
    }
    Ok(fields)
}

/// The documents of `rows`, which share one layout, in their order, with the grant for the copy.
fn gather_documents(
    rows: &[(&arrow_array::StructArray, usize)], memory: &Arc<MemoryBudget>,
) -> Result<(arrow_array::ArrayRef, Arc<rtdb_budget::memory::MemoryReservation>)> {
    let Some((first, _)) = rows.first() else { return Err(no_document()); };
    let field = arrow_schema::Field::new("doc", first.data_type().clone(), false);
    let bound = rows.iter().try_fold(4096usize, |bytes, &(document, row)| {
        let cell = rtdb_columnar::estimate_event_copy_cell_bytes(&field, document, row)?;
        step::copy_charge(bytes, cell).ok_or_else(overflow)
    })?;
    let grant = memory.reserve(bound)?;
    let mut sources: Vec<&arrow_array::StructArray> = Vec::new();
    let picks = rows.iter().map(|&(document, row)| {
        let found = sources.iter().position(|source| std::ptr::eq(*source, document));
        let (source, append) = step::source_index(found, sources.len());
        if append { sources.push(document); }
        Some((source, row))
    }).collect::<Vec<_>>();
    let sources = sources.into_iter().map(|source| source as &dyn Array).collect::<Vec<_>>();
    Ok((rtdb_columnar::copy_event_cells(&sources, &picks)?, grant))
}

fn mutation_run_batch(
    input: &dyn Array, document: &arrow_array::StructArray, rows: std::ops::Range<usize>,
    read_header: impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let _headers = memory.reserve(rtdb_fold_persisted::live::IndexBatch::header_bytes(rows.len())?)?;
    let mut headers = Vec::with_capacity(rows.len());
    for row in rows.clone() {
        // Invalid later headers must be ordered against the earlier rows' admission.
        let Ok(header) = read_header(row) else { return Ok(None); };
        headers.push(header);
    }
    encode_run(input, document, rows, &headers, memory)
}

fn encode_run(
    input: &dyn Array, document: &arrow_array::StructArray, rows: std::ops::Range<usize>,
    headers: &[EventHeader], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let locate = |row| mutation_document(input, row).ok_or_else(no_document);
    let (_, first) = locate(rows.start)?;
    let mut route = step::Run::Slice;
    for (position, row) in rows.clone().enumerate() {
        let Some((source, offset)) = mutation_document(input, row) else { return interleave_run(input, rows, headers, memory); };
        route = step::run_step(route, std::ptr::eq(source, document), first, position, offset);
    }
    encode_selected(route, input, document, rows, first, headers, memory)
}

fn encode_selected(
    route: step::Run, input: &dyn Array, document: &arrow_array::StructArray, rows: std::ops::Range<usize>,
    first: usize, headers: &[EventHeader], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    match route {
        step::Run::Slice => {
            let content = stored_page(&document.slice(first, rows.len()), memory)?;
            rtdb_format::batch::funded_put_batch(Arc::new(content), headers, memory).map(Some)
        }
        step::Run::Gather => {
            let rows = rows.map(|row| mutation_document(input, row).ok_or_else(no_document)).collect::<Result<Vec<_>>>()?;
            let (content, _copy) = gather_documents(&rows, memory)?;
            stored_put_batch(content.as_ref(), headers, memory).map(Some)
        }
        step::Run::Interleave => interleave_run(input, rows, headers, memory),
    }
}

fn interleave_run(
    input: &dyn Array, rows: std::ops::Range<usize>, headers: &[EventHeader], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    use rtdb_budget::credit::{Credit, try_funded_vec_with_capacity};
    let credit = Credit::with_chunk(memory, 0);
    let selections = sorted_selections(input, rows, &credit)?;
    let mut by_first_use = try_funded_vec_with_capacity(selections.len(), credit.allocator())?;
    for group in selections.chunk_by(|left, right| left.0 == right.0) {
        let &[(_, first, source, _), ..] = group else { continue };
        // A single put of a larger retained array can compact its masked payload cells.
        if !step::interleave_source(source.get_array_memory_size()) { return Ok(None); }
        by_first_use.push((first, source, group));
    }
    by_first_use.sort_unstable_by_key(|&(first, _, _)| first);
    interleave_groups(&by_first_use, selections.len(), headers, memory, &credit)
}

type Selection<'a> = (usize, usize, &'a dyn Array, usize);

fn sorted_selections<'a>(
    input: &'a dyn Array, rows: std::ops::Range<usize>, credit: &rtdb_budget::credit::Credit,
) -> Result<rtdb_budget::credit::FundedVec<Selection<'a>>> {
    let mut selections = rtdb_budget::credit::try_funded_vec_with_capacity(rows.len(), credit.allocator())?;
    for (position, row) in rows.enumerate() {
        let (source, offset) = mutation_document(input, row).ok_or_else(no_document)?;
        selections.push((std::ptr::from_ref(source).addr(), position, source as &dyn Array, offset));
    }
    selections.sort_unstable_by_key(|&(address, position, _, _)| (address, position));
    Ok(selections)
}

fn interleave_groups(
    by_first_use: &[(usize, &dyn Array, &[Selection<'_>])], count: usize, headers: &[EventHeader],
    memory: &Arc<MemoryBudget>, credit: &rtdb_budget::credit::Credit,
) -> Result<Option<FundedBatch>> {
    use rtdb_budget::credit::{try_funded_vec_with_capacity, try_push};
    let mut sources = try_funded_vec_with_capacity(by_first_use.len(), credit.allocator())?;
    let mut picks = try_funded_vec_with_capacity(count, credit.allocator())?;
    picks.resize(count, (0, 0));
    for (index, (_, source, group)) in by_first_use.iter().enumerate() {
        try_push(&mut sources, *source)?;
        for &(_, row, _, offset) in *group {
            *picks.get_mut(row).ok_or_else(no_document)? = (index, offset);
        }
    }
    finish_interleave(&sources, &picks, headers, memory)
}

fn finish_interleave(
    sources: &[&dyn Array], picks: &[(usize, usize)], headers: &[EventHeader], memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    let content = match rtdb_columnar::kernel::interleave_from_arrays(sources, picks, memory) {
        Ok(content) => content,
        Err(error) => {
            use rtdb_value::error::{BusyKind, Kind};
            return step::interleave_failure(matches!(error.kind, Kind::Busy(BusyKind::ResourceExhausted)), matches!(error.kind, Kind::Fault(_)), error);
        }
    };
    stored_put_batch(content.array().as_ref(), headers, memory).map(Some)
}

/// The puts of documents that were gathered into buffers of their own.
fn stored_put_batch(documents: &dyn Array, headers: &[EventHeader], memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let content = stored_page(documents.as_struct_opt().ok_or_else(no_document)?, memory)?;
    rtdb_format::batch::owned_put_batch(Arc::new(content), headers, None, memory)
}

/// A put's output with the `_iid` its rows' document `_id`s have in their table, at the place of their locality value
/// in a placed table (SHARD-v1 §7): SQL derives no iid, the resolver does.
fn with_put_iids_funded(page: &FundedBatch, iids: &RowIids, memory: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let derived = derive_put_iids(page.as_record_batch(), iids, memory)?;
    page.with_appended_column(arrow_schema::Field::new("_iid", DataType::FixedSizeBinary(16), false), derived)
}

fn derive_put_iids(batch: &RecordBatch, iids: &RowIids, memory: &Arc<MemoryBudget>) -> Result<rtdb_columnar::FundedColumn> {
    use rtdb_columnar::{FundedColumnBuilder, FundedFixedSizeBinaryBuilder};

    let rows = batch.num_rows();
    let documents = batch.column_by_name("doc")
        .ok_or_else(|| Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Put mutation has no document column"))?;
    let credit = rtdb_budget::credit::Credit::with_chunk(memory, 0);
    let mut derived = FundedFixedSizeBinaryBuilder::with_capacity(&credit, rows, 16)?;
    let mut active: Option<PutKeyColumns<'_>> = None;
    for row in 0..rows {
        let (document, offset) = mutation_document(documents.as_ref(), row).ok_or_else(no_document)?;
        let keys = match &mut active {
            Some(keys) if std::ptr::eq(keys.document, document) => keys,
            slot => slot.insert(PutKeyColumns::new(document, iids)?),
        };
        derived.append_value(&keys.iid(offset)?.0)?;
    }
    derived.finish()
}

type PutKeyField<'a> = (rtdb_columnar::ColumnReader<'a>, &'a dyn Array);

/// Only the current struct owns a pair of readers, even when the page alternates union legs.
struct PutKeyColumns<'a> {
    document: &'a arrow_array::StructArray,
    iids: &'a RowIids,
    id: PutKeyField<'a>,
    locality: Option<PutKeyField<'a>>,
}

impl<'a> PutKeyColumns<'a> {
    fn field(document: &'a arrow_array::StructArray, name: &str) -> Result<Option<PutKeyField<'a>>> {
        let Some((index, field)) = document.fields().find(name) else { return Ok(None); };
        Ok(Some((rtdb_columnar::ColumnReader::new(field)?, document.column(index).as_ref())))
    }

    fn new(document: &'a arrow_array::StructArray, iids: &'a RowIids) -> Result<Self> {
        let id = Self::field(document, "_id")?.ok_or_else(|| Anomaly::invalid_entity_id("A put document has no _id"))?;
        Ok(Self { document, iids, id, locality: None })
    }

    fn iid(&mut self, offset: usize) -> Result<Iid> {
        let (reader, column) = &self.id;
        let owned;
        let id = match reader.borrow_entity_id(*column, offset) {
            Some(id) => id,
            None => {
                // Preserve the cell decoder's exact error before judging an unsupported id.
                owned = reader.read(*column, offset)?.entity_id()?;
                (&owned).into()
            }
        };
        super::transaction_writes::document_iid(self.iids, id, |name| {
            if self.locality.is_none() { self.locality = Self::field(self.document, name)?; }
            self.locality.as_ref().map(|(reader, column)| reader.read(*column, offset)).transpose()
        })
    }
}

pub(super) fn mutation_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<OutputColumn<'a>> {
    let schema = batch.schema_ref();
    let index = schema.index_of(name).map_err(|error| Anomaly::from_code(rtdb_columnar::errors::MUTATION_SCHEMA, error.to_string()))?;
    OutputColumn::new(schema.field(index), batch.column(index).as_ref())
}

#[derive(Clone, Copy)]
pub(super) enum Tombstone {
    Delete,
    Erase,
}

pub(super) fn stage_tombstones(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, batch: &RecordBatch,
    kind: Tombstone, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let system_time = buffer.tx_key().system_time;
    if let Ok(Some(())) = tombstone_batch(batch, kind, system_time, memory)
        .and_then(|page| page.map(|page| buffer.append_batch(table, page)).transpose())
    {
        return Ok(());
    }
    // Row staging can fail on an earlier row than a whole-page validation or reservation.
    tombstone_events(batch, kind, system_time, |event| buffer.append_to(table, event).map(drop))
}

fn direct_times(times: Option<&(OutputColumn<'_>, OutputColumn<'_>)>) -> bool {
    match times {
        None => true,
        Some((from, to)) => step::direct_intervals(matches!(&from.0, ColumnLayout::Times(_)), matches!(&to.0, ColumnLayout::Times(_))),
    }
}

fn tombstone_batch(
    batch: &RecordBatch, kind: Tombstone, system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedBatch>> {
    if batch.num_rows() == 0 { return Ok(None); }
    let ColumnLayout::Iids(iids) = mutation_column(batch, "_iid")?.0 else { return Ok(None); };
    let times = tombstone_times(batch, kind)?;
    if !direct_times(times.as_ref())
    {
        return Ok(None);
    }
    let intervals = times.map(|(from, to)| {
        (0..batch.num_rows()).map(move |row| interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?))
    });
    rtdb_format::batch::owned_tombstone_batch(iids, system_time, intervals, memory).map(Some)
}

fn tombstone_times(batch: &RecordBatch, kind: Tombstone) -> Result<Option<(OutputColumn<'_>, OutputColumn<'_>)>> {
    match kind {
        Tombstone::Delete => Ok(Some((mutation_column(batch, "_valid_from")?, mutation_column(batch, "_valid_to")?))),
        Tombstone::Erase => Ok(None),
    }
}

fn tombstone_events(
    batch: &RecordBatch, kind: Tombstone, system_time: Timestamp, mut append: impl FnMut(StoredEvent) -> Result<()>,
) -> Result<()> {
    let iids = mutation_column(batch, "_iid")?;
    let times = tombstone_times(batch, kind)?;
    for row in 0..batch.num_rows() {
        let iid = iids.iid(row)?;
        let (valid_time, operation) = match &times {
            Some((from, to)) => (interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)?, StoredOperation::DELETE),
            None => (Interval::ALL, StoredOperation::Erase),
        };
        append(StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: system_time, valid_time, operation, recency: None })?;
    }
    Ok(())
}

/// One column of a mutation's output, read through its typed array where its layout is the one the event field takes,
/// and cell by cell as `read_value` reads it otherwise.
pub(super) struct OutputColumn<'a>(ColumnLayout<'a>);

enum ColumnLayout<'a> {
    Iids(&'a arrow_array::FixedSizeBinaryArray),
    Times(&'a arrow_array::TimestampMicrosecondArray),
    Struct { array: &'a arrow_array::StructArray, children: Children<'a> },
    Cells(rtdb_columnar::ColumnReader<'a>, &'a dyn arrow_array::Array),
}

type Children<'a> = Vec<(&'a String, Option<(LogicalType, &'a arrow_schema::Field)>)>;

fn struct_children<'a>(fields: &'a arrow_schema::Fields, types: &StructFields<LogicalType>) -> Option<Children<'a>> {
    fields.iter().map(|child| match types.get(child.name()) {
        Some(LogicalType::Nothing) => Some((child.name(), None)),
        Some(logical) => Some((child.name(), Some((logical.clone(), child.as_ref())))),
        None => None,
    }).collect()
}

fn read_struct(array: &arrow_array::StructArray, children: &Children<'_>, row: usize) -> Result<Value> {
    if row >= array.len() { return Err(Anomaly::from_code(rtdb_columnar::errors::ROW_INDEX, "Cell index exceeds array length")); }
    if array.is_null(row) { return Ok(Value::Null); }
    let mut values = StructFields::with_capacity(children.len());
    for (index, (name, child)) in children.iter().enumerate() {
        let value = match child { None => Value::Undefined, Some((logical, field)) => rtdb_columnar::read_value_as(logical, field, array.column(index).as_ref(), row)? };
        values.insert((*name).clone(), value);
    }
    Ok(Value::Struct(values))
}

fn typed_layout<'a>(
    logical: &LogicalType, physical: &'a DataType, array: &'a dyn Array,
) -> Option<ColumnLayout<'a>> {
    let any = array.as_any();
    match (logical, physical) {
        (LogicalType::Scalar(ScalarType::FixedSizeBinary(16)), DataType::FixedSizeBinary(16)) =>
            any.downcast_ref().map(ColumnLayout::Iids),
        (LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(_) }), DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _)) =>
            any.downcast_ref().map(ColumnLayout::Times),
        (LogicalType::Struct(types), DataType::Struct(fields)) =>
            Some(ColumnLayout::Struct { children: struct_children(fields, types)?, array: any.downcast_ref()? }),
        _ => None,
    }
}

fn read_cells(reader: &rtdb_columnar::ColumnReader<'_>, array: &dyn Array, row: usize) -> Result<Value> {
    // A Null-typed column has the bottom logical type, which the reader refuses to read.
    if array.data_type() == &DataType::Null { return Ok(Value::Null); }
    reader.read(array, row)
}

fn nullable_value(array: &dyn Array, row: usize, value: impl FnOnce() -> Value) -> Value {
    if array.is_null(row) { Value::Null } else { value() }
}

impl<'a> OutputColumn<'a> {
    pub(super) fn new(field: &'a arrow_schema::Field, array: &'a dyn Array) -> Result<Self> {
        let reader = rtdb_columnar::ColumnReader::new(field)?;
        let logical = match reader.logical() { LogicalType::Maybe(inner) => inner.as_ref(), logical => logical };
        Ok(Self(match typed_layout(logical, field.data_type(), array) {
            Some(layout) => layout,
            None => ColumnLayout::Cells(reader, array),
        }))
    }
    pub(super) fn read(&self, row: usize) -> Result<Value> {
        match &self.0 {
            ColumnLayout::Struct { array, children } => read_struct(array, children, row),
            ColumnLayout::Cells(reader, array) => read_cells(reader, *array, row),
            ColumnLayout::Iids(array) => Ok(nullable_value(*array, row, || Value::FixedSizeBinary(array.value(row).to_vec()))),
            ColumnLayout::Times(array) => Ok(nullable_value(*array, row, || time_value(Timestamp(array.value(row))))),
        }
    }
    pub(super) fn iid(&self, row: usize) -> Result<Iid> {
        let invalid = || Anomaly::invalid_entity_id("Mutation IID is null or invalid");
        match &self.0 {
            ColumnLayout::Iids(array) => if array.is_null(row) { Err(invalid()) } else { Iid::from_slice(array.value(row)) },
            _ => match self.read(row)? { Value::FixedSizeBinary(bytes) => Iid::from_slice(&bytes), _ => Err(invalid()) },
        }
    }
    pub(super) fn time(&self, row: usize, fallback: Timestamp) -> Result<Timestamp> {
        match &self.0 {
            ColumnLayout::Times(array) => Ok(if array.is_null(row) { fallback } else { Timestamp(array.value(row)) }),
            _ => timestamp(&self.read(row)?, fallback),
        }
    }
}

fn timestamp(value: &Value, fallback: Timestamp) -> Result<Timestamp> {
    match value { Value::Null | Value::Undefined => Ok(fallback), Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some(_), .. } => Ok(Timestamp(*value)), _ => Err(Anomaly::from_code(crate::errors::INVALID_TIMESTAMP_COL_TYPE, "Invalid timestamp col type")) }
}

#[cfg(test)]
mod tests;
