use std::sync::Arc;

use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Schema};
use rtdb_columnar::OwnedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_persisted::{live::TransactionBuffer, snapshot::Snapshot};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_tx::{ArrowDocuments, overflow, values::{IngestMode, plain_scalar_field}};
use rtdb_keys::lineage::RowIids;
use rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval}, id::{Iid, TableRef}, logical::{LogicalType, ScalarType, TimeUnit}, ordered::StructFields, timestamp::Timestamp, value::Value};

use super::{interval, time_value};

/// Stages a SQL put's output in `table`, each row keyed as `rows` keys it (SHARD-v1 §7). An update moving a row of a
/// table placed by a column to another place deletes it at its previous iid first ([`stage_moves`]).
pub(super) fn stage_put(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, rows: &RowIids, page: &OwnedBatch, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let (page, _iids) = with_put_iids(page, rows, memory)?;
    if rows.locality_column().is_some() {
        stage_moves(buffer, table, page.batch())?;
    }
    stage_put_with_iids(buffer, table, &page, memory)
}

/// Deletes, over the valid time its put covers, each row an update's put moves: one whose iid, keyed by the locality
/// value the update assigned it (`_iid`), is not the iid it was read at ([`rtdb_sql::PREVIOUS_IID`]). A row of a table
/// placed by a column is keyed by its locality value as well as its `_id` (SHARD-v1 §7), so the moved row is a put at
/// its new place and a delete at its old one, and the update leaves one row. A put that is no update, or moves nothing,
/// stages no delete.
fn stage_moves(buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, batch: &RecordBatch) -> Result<()> {
    let Ok(index) = batch.schema_ref().index_of(rtdb_sql::PREVIOUS_IID) else { return Ok(()) };
    let previous = OutputColumn::new(batch.schema_ref().field(index), batch.column(index).as_ref())?;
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
            operation: StoredOperation::Delete, recency: None,
        })?;
    }
    Ok(())
}

pub(in crate::resolver) fn encode_argument_put(
    first: OwnedBatch, rest: Vec<OwnedBatch>, iids: &RowIids,
    system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    let (first, _first_iids) = {
        let derived = with_put_iids(&first, iids, memory)?;
        drop(first);
        derived
    };
    let (rest, _rest_iids): (Vec<_>, Vec<_>) = rest.into_iter()
        .map(|page| with_put_iids(&page, iids, memory)).collect::<Result<Vec<_>>>()?.into_iter().unzip();
    assemble_mutation_put_batch(PutPages::Buffered { first: first.batch(), rest: &rest }, system_time, memory)
}

fn stage_put_with_iids(
    buffer: &mut TransactionBuffer<Snapshot>, table: &TableRef, page: &OwnedBatch, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let batch = page.batch();
    if batch.num_rows() == 0 { return Ok(()); }
    let system_time = buffer.tx_key().system_time;
    if let Some(put) = mutation_put_batch(page, system_time, memory)? { return buffer.append_batch(table, put); }

    let iids = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    let documents = batch.column_by_name("doc")
        .ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document column"))?;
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
    let mut start = 0;
    while start < batch.num_rows() {
        let Some((document, _)) = mutation_document(documents.as_ref(), start) else {
            read_header(start)?;
            return Err(Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document"));
        };
        let end = mutation_document_run(documents.as_ref(), start, document);
        let gathered_end = if end == start + 1 {
            alternating_document_run(documents.as_ref(), start, document)
        } else { end };
        if gathered_end > start + 1
            && let Some(batch) = mutation_run_batch(documents.as_ref(), document, start..gathered_end, &read_header, memory)? {
            buffer.append_batch(table, batch)?;
            start = gathered_end;
            continue;
        }
        for row in start..end {
            let header = read_header(row)?;
            let (document, index) = mutation_document(documents.as_ref(), row).expect("A document run has a struct at every position");
            let content = document.slice(index, 1);
            let batch = rtdb_format::data::funded_put_batch(Arc::new(content), &[header], memory)?;
            buffer.append_batch(table, batch)?;
        }
        start = end;
    }
    Ok(())
}

fn mutation_put_batch(page: &OwnedBatch, system_time: Timestamp, memory: &Arc<MemoryBudget>) -> Result<Option<OwnedBatch>> {
    assemble_mutation_put_batch(PutPages::Funded(page), system_time, memory)
}

pub(in crate::resolver) fn scalar_mutation_put_field(field: &arrow_schema::Field) -> bool {
    plain_scalar_field(field) && !matches!(field.data_type(), DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64)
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

enum PutPages<'a> {
    Funded(&'a OwnedBatch),
    Buffered { first: &'a RecordBatch, rest: &'a [OwnedBatch] },
}

fn assemble_mutation_put_batch(
    pages: PutPages<'_>, system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    let (batch, rest) = match &pages {
        PutPages::Funded(page) => (page.batch(), &[][..]),
        PutPages::Buffered { first, rest } => (*first, *rest),
    };
    let Some((index, _)) = batch.schema_ref().column_with_name("doc") else { return Ok(None); };
    let Some(content) = batch.column(index).as_struct_opt() else { return Ok(None); };
    if content.is_empty() || content.null_count() != 0 { return Ok(None); }
    let scalar = content.fields().iter().all(|field| scalar_mutation_put_field(field));
    if !scalar && !rest.is_empty() { return Ok(None); }
    // A nullable field stores the scalar leg before null. When a later write adds a different type,
    // a null seen before the first scalar must still take its position in the transaction's union.
    if scalar && content.columns().iter().any(|array| array.is_null(0) && array.null_count() != array.len()) {
        return Ok(None);
    }

    let first_headers = mutation_put_headers(batch, system_time)?;
    let rows = rest.iter().try_fold(batch.num_rows(), |rows, page| {
        rows.checked_add(page.batch().num_rows()).ok_or_else(overflow)
    })?;
    let bound = content.fields().iter().try_fold(4096usize, |bytes, field| {
        bytes.checked_add(field.size().checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow)
    })?.checked_add(rtdb_fold_persisted::live::IndexBatch::header_bytes(rows)?).ok_or_else(overflow)?;
    let _scratch = memory.reserve(bound)?;
    let mut headers = Vec::with_capacity(rows);
    let header_pages = std::iter::once(Ok(first_headers)).chain(
        rest.iter().map(|page| mutation_put_headers(page.batch(), system_time)),
    );
    for page in header_pages {
        for header in page? {
            // The row path orders header errors against admission of earlier documents.
            let Ok(header) = header else { return Ok(None); };
            headers.push(header);
        }
    }
    if !scalar {
        let content = RecordBatch::from(content.clone());
        let Some(documents) = ArrowDocuments::from_canonical_ingest(&content, IngestMode::Mutation, memory)? else { return Ok(None); };
        return rtdb_format::data::owned_put_batch(Arc::new(documents.array().clone()), &headers, None, memory).map(Some);
    }
    if matches!(pages, PutPages::Funded(_)) {
        let Some(documents) = ArrowDocuments::from_scalar_mutation_page(content, memory)? else { return Ok(None); };
        return rtdb_format::data::funded_put_batch(Arc::new(documents.array().clone()), &headers, memory).map(Some);
    }
    let documents = || {
        std::iter::once(content).chain(rest.iter().map(move |page| page.batch().column(index).as_struct()))
    };
    let source_list_bytes = rest.len().checked_mul(2 * std::mem::size_of::<&dyn Array>()).ok_or_else(overflow)?;
    let copy_bound = documents().flat_map(|document| document.columns()).try_fold(
        rows.checked_mul(64).and_then(|bytes| bytes.checked_add(4096))
            .and_then(|bytes| bytes.checked_add(source_list_bytes)).ok_or_else(overflow)?,
        |bytes, array| bytes.checked_add(array.get_array_memory_size().checked_mul(4).ok_or_else(overflow)?).ok_or_else(overflow),
    )?;
    let _copy = memory.reserve(copy_bound)?;
    let mut cells = Vec::with_capacity(rows);
    for (source, document) in documents().enumerate() {
        cells.extend((0..document.len()).map(|row| Some((source, row))));
    }
    let mut sources = Vec::new();
    let columns = content.columns().iter().enumerate().map(|(column, array)| {
        if rest.is_empty() {
            return rtdb_columnar::copy_nullable_cells(&[array.as_ref()], &cells);
        }
        sources.clear();
        sources.extend(documents().map(|document| document.column(column).as_ref()));
        rtdb_columnar::copy_nullable_cells(&sources, &cells)
    }).collect::<Result<Vec<_>>>()?;
    let schema = Arc::new(Schema::new(content.fields().clone()));
    let content = RecordBatch::try_new(schema, columns).map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    let Some(documents) = ArrowDocuments::from_record_batch(&content, memory)? else { return Ok(None); };
    rtdb_format::data::owned_put_batch(Arc::new(documents.array().clone()), &headers, None, memory).map(Some)
}

fn mutation_document(array: &dyn Array, row: usize) -> Option<(&arrow_array::StructArray, usize)> {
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
    (start..array.len()).find(|&row| {
        let Some((source, _)) = mutation_document(array, row) else { return true; };
        source.fields() != document.fields()
            || row + 1 < array.len() && mutation_document(array, row + 1).is_some_and(|(next, _)| std::ptr::eq(next, source))
    }).unwrap_or(array.len())
}

struct MutationPut<'a> {
    document: &'a arrow_array::StructArray,
    row: usize,
    header: EventHeader,
}

impl rtdb_format::data::EncodedEvent for MutationPut<'_> {
    fn header(&self) -> EventHeader { self.header }
    fn recency(&self) -> Option<Timestamp> { None }
    fn put_within(&self, fields: &StructFields<LogicalType>) -> bool {
        self.document.fields().iter().all(|field| fields.contains_key(field.name()))
    }
    fn put_cell(&self, name: &str, ty: &LogicalType) -> Result<std::borrow::Cow<'_, Value>> {
        let Some(index) = self.document.fields().iter().position(|field| field.name() == name) else {
            return Ok(std::borrow::Cow::Owned(match ty { LogicalType::Nothing => Value::Undefined, _ => Value::Null }));
        };
        let field = &self.document.fields()[index];
        let value = match rtdb_columnar::from_field(field)? {
            LogicalType::Nothing => Value::Undefined,
            stored => rtdb_columnar::read_value_as(&stored, field, self.document.column(index).as_ref(), self.row)?,
        };
        Ok(std::borrow::Cow::Owned(value))
    }
    fn put_column(&self, name: &str) -> Option<rtdb_format::data::PutColumn<'_>> {
        use rtdb_format::data::PutColumn;
        Some(match self.document.fields().iter().position(|field| field.name() == name) {
            Some(index) => PutColumn::Stored(&self.document.fields()[index], self.document.column(index).as_ref(), self.row),
            None => PutColumn::Absent,
        })
    }
}

fn mutation_layout_batch(
    input: &dyn Array, read_header: impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(OwnedBatch, StructFields<LogicalType>)>> {
    let Some((first, _)) = mutation_document(input, 0) else { return Ok(None); };
    if (1..input.len()).all(|row| mutation_document(input, row).is_some_and(|(source, _)| source.fields() == first.fields())) {
        return Ok(None);
    }

    let bound = input.len().checked_mul(256).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
    let mut scratch = memory.reserve(bound)?;
    let mut puts = Vec::with_capacity(input.len());
    let mut layouts = std::collections::HashSet::new();
    let mut declared = StructFields::<LogicalType>::new();
    let mut observed: Option<StructFields<LogicalType>> = None;
    for position in 0..input.len() {
        let Some((document, row)) = mutation_document(input, position) else { return Ok(None); };
        let header = read_header(position)?;
        if layouts.insert(document.fields()) {
            let lease = Arc::get_mut(&mut scratch).expect("The put selection owns its layouts");
            let bytes = document.fields().iter().try_fold(lease.bytes(), |bytes, field| {
                bytes.checked_add(field.size().checked_mul(16).ok_or_else(overflow)?).ok_or_else(overflow)
            })?;
            lease.grow_to(bytes)?;
            let fields = document.fields().iter().map(|field| {
                Ok((field.name().clone(), rtdb_columnar::from_field(field)?))
            }).collect::<Result<StructFields<_>>>()?;
            for (name, ty) in fields.iter() {
                let ty = declared.get(name).map_or_else(|| ty.clone(), |old| old.join(ty));
                declared.insert(name.clone(), ty);
            }
            observed = Some(match observed {
                Some(previous) => rtdb_format::relation_types::merge_column_types(&previous, &fields),
                None => fields,
            });
        }
        puts.push(MutationPut { document, row, header });
    }
    let batch = rtdb_format::data::owned_event_batch(&puts, observed, true, memory)?;
    Ok(Some((batch, declared)))
}

fn interleave_slot_bytes(ty: &DataType) -> Result<usize> {
    let children = match ty {
        DataType::Struct(fields) => fields.iter().try_fold(0usize, |bytes, field| {
            bytes.checked_add(interleave_slot_bytes(field.data_type())?).ok_or_else(overflow)
        })?,
        DataType::Union(fields, _) => fields.iter().try_fold(0usize, |bytes, (_, field)| {
            bytes.checked_add(interleave_slot_bytes(field.data_type())?).ok_or_else(overflow)
        })?,
        DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field)
        | DataType::LargeListView(field) | DataType::Map(field, _) => interleave_slot_bytes(field.data_type())?,
        DataType::FixedSizeList(field, width) => interleave_slot_bytes(field.data_type())?
            .checked_mul(usize::try_from(*width).map_err(|_| overflow())?).ok_or_else(overflow)?,
        DataType::RunEndEncoded(ends, values) => interleave_slot_bytes(ends.data_type())?
            .checked_add(interleave_slot_bytes(values.data_type())?).ok_or_else(overflow)?,
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| overflow())?,
        ty => ty.primitive_width().unwrap_or_default(),
    };
    children.checked_add(32).ok_or_else(overflow)
}

fn interleave_offsets<O: arrow_buffer::ArrowNativeType>(offsets: &[O], row: usize) -> std::ops::Range<usize> {
    offsets[row].as_usize()..offsets[row + 1].as_usize()
}

fn interleave_cell_payload(array: &dyn Array, row: usize) -> Result<usize> {
    use arrow_array::types::{Int16Type, Int32Type, Int64Type};
    use arrow_schema::UnionMode;

    let payload = |array: &dyn Array, mut rows: std::ops::Range<usize>, initial| {
        if array.data_type().primitive_width().is_some() || matches!(array.data_type(),
            DataType::Null | DataType::Boolean | DataType::FixedSizeBinary(_) | DataType::Dictionary(..)
            | DataType::Utf8View | DataType::BinaryView) {
            return Ok(initial);
        }
        rows.try_fold(initial, |bytes: usize, row| {
            bytes.checked_add(interleave_cell_payload(array, row)?).ok_or_else(overflow)
        })
    };
    let list = |values: &dyn Array, rows: std::ops::Range<usize>| {
        let bytes = interleave_slot_bytes(values.data_type())?.checked_mul(rows.len()).ok_or_else(overflow)?;
        payload(values, rows, bytes)
    };
    // Arrow interleave can copy variable-width payload under a null mask.
    match array.data_type() {
        DataType::Utf8 => Ok(interleave_offsets(array.as_string::<i32>().value_offsets(), row).len()),
        DataType::LargeUtf8 => Ok(interleave_offsets(array.as_string::<i64>().value_offsets(), row).len()),
        DataType::Binary => Ok(interleave_offsets(array.as_binary::<i32>().value_offsets(), row).len()),
        DataType::LargeBinary => Ok(interleave_offsets(array.as_binary::<i64>().value_offsets(), row).len()),
        DataType::Struct(_) => array.as_struct().columns().iter().try_fold(0usize, |bytes, column| {
            bytes.checked_add(interleave_cell_payload(column.as_ref(), row)?).ok_or_else(overflow)
        }),
        DataType::List(_) => {
            let array = array.as_list::<i32>();
            list(array.values().as_ref(), interleave_offsets(array.value_offsets(), row))
        }
        DataType::LargeList(_) => {
            let array = array.as_list::<i64>();
            list(array.values().as_ref(), interleave_offsets(array.value_offsets(), row))
        }
        DataType::ListView(_) => {
            let array = array.as_list_view::<i32>();
            let start = array.value_offset(row) as usize;
            let end = start.checked_add(array.value_size(row) as usize).ok_or_else(overflow)?;
            list(array.values().as_ref(), start..end)
        }
        DataType::LargeListView(_) => {
            let array = array.as_list_view::<i64>();
            let start = array.value_offset(row) as usize;
            let end = start.checked_add(array.value_size(row) as usize).ok_or_else(overflow)?;
            list(array.values().as_ref(), start..end)
        }
        DataType::FixedSizeList(_, width) => {
            let array = array.as_fixed_size_list();
            let start = array.value_offset(row) as usize;
            let end = start.checked_add(*width as usize).ok_or_else(overflow)?;
            payload(array.values().as_ref(), start..end, 0)
        }
        DataType::Map(..) => {
            let array = array.as_map();
            list(array.entries(), interleave_offsets(array.value_offsets(), row))
        }
        DataType::Union(_, UnionMode::Dense) => {
            let array = array.as_union();
            interleave_cell_payload(array.child(array.type_id(row)).as_ref(), array.value_offset(row))
        }
        DataType::Union(fields, UnionMode::Sparse) => {
            let array = array.as_union();
            fields.iter().try_fold(0usize, |bytes, (id, _)| {
                bytes.checked_add(interleave_cell_payload(array.child(id).as_ref(), array.value_offset(row))?).ok_or_else(overflow)
            })
        }
        DataType::RunEndEncoded(ends, _) => {
            let (values, index) = match ends.data_type() {
                DataType::Int16 => { let array = array.as_run::<Int16Type>(); (array.values(), array.get_physical_index(row)) }
                DataType::Int32 => { let array = array.as_run::<Int32Type>(); (array.values(), array.get_physical_index(row)) }
                DataType::Int64 => { let array = array.as_run::<Int64Type>(); (array.values(), array.get_physical_index(row)) }
                _ => unreachable!("Arrow run ends are signed integers"),
            };
            interleave_cell_payload(values.as_ref(), index)
        }
        _ => Ok(0),
    }
}

fn mutation_run_batch(
    input: &dyn Array, document: &arrow_array::StructArray, rows: std::ops::Range<usize>,
    read_header: impl Fn(usize) -> Result<EventHeader>, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    let _headers = memory.reserve(rtdb_fold_persisted::live::IndexBatch::header_bytes(rows.len())?)?;
    let mut headers = Vec::with_capacity(rows.len());
    for row in rows.clone() {
        // Invalid later headers must be ordered against the earlier rows' admission.
        let Ok(header) = read_header(row) else { return Ok(None); };
        headers.push(header);
    }
    let locate = |row| mutation_document(input, row).expect("A document run has a struct at every position");
    let (_, first) = locate(rows.start);
    let same_source = rows.clone().all(|row| std::ptr::eq(locate(row).0, document));
    if rows.clone().enumerate().all(|(position, row)| {
        let (source, offset) = locate(row);
        std::ptr::eq(source, document) && offset == first + position
    }) {
        return rtdb_format::data::funded_put_batch(
            Arc::new(document.slice(first, rows.len())), &headers, memory,
        ).map(Some);
    }
    let (content, _copy) = if same_source {
        let field = arrow_schema::Field::new("doc", document.data_type().clone(), false);
        let bound = rows.clone().try_fold(4096usize, |bytes, row| {
            rtdb_columnar::estimate_event_copy_cell_bytes(&field, document, locate(row).1)?
                .checked_mul(4).and_then(|cell| bytes.checked_add(cell)).ok_or_else(overflow)
        })?;
        let copy = memory.reserve(bound)?;
        let picks = rows.map(|row| Some((0, locate(row).1))).collect::<Vec<_>>();
        (rtdb_columnar::copy_event_cells(&[document], &picks)?, copy)
    } else {
        let inventory = rows.len().checked_mul(128).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
        let mut inventory = memory.reserve(inventory)?;
        let mut sources = Vec::<&dyn Array>::new();
        let mut slots = std::collections::HashMap::new();
        let mut picks = Vec::with_capacity(rows.len());
        for row in rows {
            let (source, offset) = locate(row);
            let entry = slots.entry(std::ptr::from_ref(source));
            let slot = match entry {
                std::collections::hash_map::Entry::Occupied(slot) => *slot.get(),
                std::collections::hash_map::Entry::Vacant(slot) => {
                    let source_bytes = source.get_array_memory_size();
                    // A single put of a larger retained array can compact its masked payload cells.
                    if source_bytes > 4096 { return Ok(None); }
                    // Arrow interleave can rebuild the full source dictionaries.
                    let lease = Arc::get_mut(&mut inventory).expect("The mutation gather owns its source inventory");
                    lease.grow_to(source_bytes.checked_mul(4).and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(overflow)?)?;
                    let index = sources.len();
                    sources.push(source);
                    *slot.insert(index)
                }
            };
            picks.push((slot, offset));
        }
        let slots_bytes = interleave_slot_bytes(document.data_type())?.checked_mul(picks.len()).ok_or_else(overflow)?;
        let payload = picks.iter().try_fold(slots_bytes, |bytes, &(source, offset)| {
            bytes.checked_add(interleave_cell_payload(sources[source], offset)?).ok_or_else(overflow)
        })?;
        let copy = memory.reserve(payload.checked_mul(4).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?)?;
        let Ok(array) = arrow_select::interleave::interleave(&sources, &picks) else { return Ok(None); };
        (array, copy)
    };
    rtdb_format::data::owned_put_batch(content, &headers, None, memory).map(Some)
}

/// A put's output with the `_iid` its rows' document `_id`s have in their table, at the place of their locality value
/// in a placed table (SHARD-v1 §7): SQL derives no iid, the resolver does.
fn with_put_iids(page: &OwnedBatch, iids: &RowIids, memory: &Arc<MemoryBudget>) -> Result<(OwnedBatch, Arc<MemoryReservation>)> {
    let batch = page.batch();
    let rows = batch.num_rows();
    let charge = memory.reserve(rows.checked_mul(std::mem::size_of::<Iid>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?)?;
    let documents = batch.column_by_name("doc")
        .ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document column"))?;
    let mut derived = arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(rows, 16);
    for row in 0..rows {
        derived.append_value(put_iid(documents.as_ref(), iids, row)?.0)
            .map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    }
    let schema = batch.schema_ref();
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(arrow_schema::Field::new("_iid", DataType::FixedSizeBinary(16), false)));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(derived.finish()));
    let batch = RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), columns)
        .map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
    Ok((page.with_retained_buffers(batch), charge))
}

fn put_iid(documents: &dyn Array, iids: &RowIids, row: usize) -> Result<Iid> {
    let (document, offset) = mutation_document(documents, row)
        .ok_or_else(|| Anomaly::fault("rtdb.tx/mutation-document", "Put mutation has no document"))?;
    let read = |name: &str| -> Result<Option<Value>> {
        let Some(index) = document.fields().iter().position(|field| field.name() == name) else { return Ok(None) };
        let field = &document.fields()[index];
        rtdb_columnar::read_value_as(&rtdb_columnar::from_field(field)?, field, document.column(index).as_ref(), offset).map(Some)
    };
    let id = read("_id")?.ok_or_else(|| Anomaly::invalid_entity_id("A put document has no _id"))?;
    let id = id.entity_id()?;
    let locality = match iids.locality_column() {
        Some(column) => Some(super::transaction_writes::locality_value(iids.table_iids().table(), column, read(column)?)?),
        None => None,
    };
    iids.of(&id, locality.as_ref()).ok_or_else(|| Anomaly::fault(rtdb_value::id::PLACEMENT_LOCALITY, "A placed row's iid was keyed without its locality value"))
}

pub(super) fn mutation_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<OutputColumn<'a>> {
    let schema = batch.schema_ref();
    let index = schema.index_of(name).map_err(|error| Anomaly::fault("rtdb.tx/mutation-schema", error.to_string()))?;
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

fn tombstone_batch(
    batch: &RecordBatch, kind: Tombstone, system_time: Timestamp, memory: &Arc<MemoryBudget>,
) -> Result<Option<OwnedBatch>> {
    if batch.num_rows() == 0 { return Ok(None); }
    let ColumnLayout::Iids(iids) = mutation_column(batch, "_iid")?.0 else { return Ok(None); };
    let times = tombstone_times(batch, kind)?;
    if let Some((from, to)) = &times
        && !matches!((&from.0, &to.0), (ColumnLayout::Times(_), ColumnLayout::Times(_)))
    {
        return Ok(None);
    }
    let intervals = times.map(|(from, to)| {
        (0..batch.num_rows()).map(move |row| interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?))
    });
    rtdb_format::data::owned_tombstone_batch(iids, system_time, intervals, memory).map(Some)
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
            Some((from, to)) => (interval(from.time(row, system_time)?, to.time(row, Timestamp::MAX)?)?, StoredOperation::Delete),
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
    Struct { array: &'a arrow_array::StructArray, children: Vec<(&'a String, Option<(LogicalType, &'a arrow_schema::Field)>)> },
    Cells(rtdb_columnar::ColumnReader<'a>, &'a dyn arrow_array::Array),
}

impl<'a> OutputColumn<'a> {
    pub(super) fn new(field: &'a arrow_schema::Field, array: &'a dyn arrow_array::Array) -> Result<Self> {
        use arrow_schema::DataType;
        let reader = rtdb_columnar::ColumnReader::new(field)?;
        let logical = match reader.logical() { LogicalType::Maybe(inner) => inner.as_ref(), logical => logical };
        let any = array.as_any();
        Ok(Self(match (logical, field.data_type()) {
            (LogicalType::Scalar(ScalarType::FixedSizeBinary(16)), DataType::FixedSizeBinary(16)) => match any.downcast_ref() { Some(array) => ColumnLayout::Iids(array), None => ColumnLayout::Cells(reader, array) },
            (LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(_) }), DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _)) => match any.downcast_ref() { Some(array) => ColumnLayout::Times(array), None => ColumnLayout::Cells(reader, array) },
            (LogicalType::Struct(types), DataType::Struct(fields)) => {
                let children = fields.iter().map(|child| match types.get(child.name()) {
                    Some(LogicalType::Nothing) => Some((child.name(), None)),
                    Some(logical) => Some((child.name(), Some((logical.clone(), child.as_ref())))),
                    None => None,
                }).collect::<Option<Vec<_>>>();
                match (children, any.downcast_ref::<arrow_array::StructArray>()) { (Some(children), Some(structs)) => ColumnLayout::Struct { array: structs, children }, _ => ColumnLayout::Cells(reader, array) }
            }
            _ => ColumnLayout::Cells(reader, array),
        }))
    }
    pub(super) fn read(&self, row: usize) -> Result<Value> {
        match &self.0 {
            ColumnLayout::Struct { array, children } => {
                if row >= array.len() { return Err(Anomaly::incorrect("rtdb/row-index", "Cell index exceeds array length")); }
                if array.is_null(row) { return Ok(Value::Null); }
                let mut values = StructFields::new();
                for (index, (name, child)) in children.iter().enumerate() {
                    let value = match child { None => Value::Undefined, Some((logical, field)) => rtdb_columnar::read_value_as(logical, field, array.column(index).as_ref(), row)? };
                    values.insert((*name).clone(), value);
                }
                Ok(Value::Struct(values))
            }
            // A Null-typed column (all of its cells null) has the bottom logical type, which the reader refuses to read.
            ColumnLayout::Cells(_, array) if array.data_type() == &arrow_schema::DataType::Null => Ok(Value::Null),
            ColumnLayout::Cells(reader, array) => reader.read(*array, row),
            ColumnLayout::Iids(array) => Ok(if array.is_null(row) { Value::Null } else { Value::FixedSizeBinary(array.value(row).to_vec()) }),
            ColumnLayout::Times(array) => Ok(if array.is_null(row) { Value::Null } else { time_value(Timestamp(array.value(row))) }),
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
    match value { Value::Null | Value::Undefined => Ok(fallback), Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: Some(_) } => Ok(Timestamp(*value)), _ => Err(Anomaly::fault("xtdb/invalid-timestamp-col-type", "Invalid timestamp col type")) }
}

#[cfg(test)]
mod tests;
