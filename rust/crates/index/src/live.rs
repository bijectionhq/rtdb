use rtdb_types::{OrderedSet, StructFields};
use rtdb_types::AnomalyKind;
#[cfg(test)]
use rtdb_types::IidReader;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, NullArray, RecordBatch, StructArray, UnionArray};
use arrow_schema::{DataType, Field, SchemaRef, UnionMode};
use rtdb_columnar::{
    BatchBuilder, EntityIdRef, MemoryBudget, MemoryReservation, OwnedBatch, copy_event_cells,
};
use rtdb_format::data::{EventBatch, StoredEvent, StoredOperation, owned_event_batch};
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, EntityId, EventHeader, EventOp, EventPosition, Iid, Interval, LogicalType, Result, RowVersion, TableIids, TableRef, Timestamp, TransactionKey, Value};

use crate::Snapshot;
use rtdb_index_live::{IndexBatch, LiveIndex, LiveTable, StagedWrite, TableWrite, identical_types};
use rtdb_types::{declare_column_types, merge_column_types};

#[derive(Default)]
struct PendingTable {
    declared: StructFields<LogicalType>,
    sql_declarations: StructFields<LogicalType>,
    events: Vec<StoredEvent>,
    batches: Vec<PendingBatch>,
    reservations: Vec<Arc<MemoryReservation>>,
}

struct PendingBatch {
    preceding_events: usize,
    batch: Arc<IndexBatch>,
    can_concat: bool,
}

impl PendingTable {
    fn position(&self) -> WritePosition {
        WritePosition { events: self.events.len(), batches: self.batches.len() }
    }

    fn compatible_runs_since(&self, written: WritePosition) -> Option<&[PendingBatch]> {
        let runs = &self.batches[written.batches..];
        if written.events != self.events.len() || runs.len() < 2 { return None; }
        let first = &runs[0].batch;
        let schema = first.arrow().schema_ref();
        (first.put_types() == &self.declared && runs.iter().all(|run| {
            run.can_concat && run.batch.arrow().schema_ref() == schema
        })).then_some(runs)
    }

    fn concat_runs(runs: &[PendingBatch], budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        let schema = runs[0].batch.arrow().schema_ref();
        let bytes = runs.iter().try_fold(4096usize, |bytes, run| {
            run.batch.arrow().get_array_memory_size().checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(|| invalid("Write batch size overflow"))
        })?;
        let mut reservation = budget.reserve(bytes)?;
        let combined = arrow_select::concat::concat_batches(schema, runs.iter().map(|run| run.batch.arrow())).map_err(invalid)?;
        Arc::get_mut(&mut reservation).expect("write concatenation owns its reservation").shrink_to(combined.get_array_memory_size())?;
        IndexBatch::from_owned_rows_of(OwnedBatch::with_reservation(combined, reservation)?, runs.iter().map(|run| run.batch.as_ref()))
    }

    fn copy_since(&self, written: WritePosition, budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        if let Some(runs) = self.compatible_runs_since(written) {
            return Self::concat_runs(runs, budget);
        }
        self.assemble_since(written, budget)
    }

    fn append_since(
        &self, written: WritePosition, segment: &LiveTable, system_time: Timestamp, budget: &Arc<MemoryBudget>,
    ) -> Result<LiveTable> {
        let batch = if written == self.position() { None } else { Some(self.copy_since(written, budget)?) };
        segment.append(&TableWrite::new(self.declared.clone(), batch), system_time)
    }

    fn assemble_since(&self, written: WritePosition, budget: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        let events = &self.events[written.events..];
        let batches = &self.batches[written.batches..];
        if batches.is_empty() {
            return IndexBatch::copy_events(events, &self.declared, budget);
        }
        if let [only] = batches && events.is_empty() && only.batch.put_types() == &self.declared {
            return Ok(Arc::clone(&only.batch));
        }
        let size_error = || invalid("Write batch size overflow");
        let positions = || batches.iter().map(|page| (page.preceding_events, Some(&page.batch)))
            .chain(std::iter::once((self.events.len(), None)));
        let event_count = batches.iter().try_fold(events.len(), |count, page| {
            count.checked_add(page.batch.len()).ok_or_else(size_error)
        })?;
        let scratch = event_count.checked_mul(512).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
        let scratch = events.iter().try_fold(scratch, |bytes, event| match &event.operation {
            StoredOperation::Put(document) => Value::document_retained_bytes(document)?.checked_mul(4)
                .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error),
            _ => Ok(bytes),
        })?;
        let scratch = batches.iter().try_fold(scratch, |bytes, page| {
            page.batch.put_types().iter().try_fold(bytes, |bytes, (name, ty)| {
                ty.retained_bytes()?.checked_add(name.len()).and_then(|size| size.checked_mul(4))
                    .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
            })
        })?;
        let _scratch = budget.reserve(scratch)?;
        let mut document_types = Vec::new();
        let mut next_event = written.events;
        for (upto, batch) in positions() {
            for event in &self.events[next_event..upto] {
                if let StoredOperation::Put(document) = &event.operation {
                    document_types.push(document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect());
                }
            }
            if let Some(batch) = batch
                && batch.headers().iter().any(|header| header.op == EventOp::Put) {
                document_types.push(batch.put_types().clone());
            }
            next_event = upto;
        }
        let fields = IndexBatch::inferred_document_put_types(&document_types).map_or_else(|| self.declared.clone(), |types| {
            declare_column_types(&types, &self.declared)
        });
        let has_put = !document_types.is_empty() || !self.declared.is_empty();

        let mut next_event = written.events;
        let mut ordered = Vec::with_capacity(event_count);
        for (upto, batch) in positions() {
            if next_event != upto {
                let rows = &self.events[next_event..upto];
                let batch = owned_event_batch(rows, has_put.then(|| fields.clone()), true, budget)?;
                EventBatch::new(batch.batch().clone())?.extend_page_events(&mut ordered)?;
            }
            if let Some(batch) = batch {
                batch.view().extend_page_events(&mut ordered)?;
            }
            next_event = upto;
        }
        IndexBatch::from_owned(owned_event_batch(&ordered, has_put.then_some(fields), true, budget)?)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct WritePosition { events: usize, batches: usize }



pub struct TransactionBuffer {
    base: Snapshot,
    tx_key: TransactionKey,
    budget: Arc<MemoryBudget>,
    tables: BTreeMap<TableRef, PendingTable>,
    next_event_ordinal: u64,
    /// Each table's transaction segment as last read, with the events and declarations it holds; a read appends only what was written since.
    segments: std::sync::Mutex<BTreeMap<TableRef, (Arc<LiveTable>, WritePosition, StructFields<LogicalType>)>>,
}

impl TransactionBuffer {
    pub fn new(base: Snapshot, tx_key: TransactionKey, budget: Arc<MemoryBudget>) -> Result<Self> {
        StagedWrite::new(tx_key, base.tx_basis(), BTreeMap::new())?;
        Ok(Self { base, tx_key, budget, tables: BTreeMap::new(), next_event_ordinal: 0, segments: Default::default() })
    }
    pub fn tx_key(&self) -> TransactionKey { self.tx_key }

    /// The key of the database this transaction writes.
    pub fn lineage_keys(&self) -> &rtdb_types::LineageKeys { self.base.lineage_keys() }

    /// The iids of `table` in the database this transaction writes.
    pub fn iids(&self, table: &TableRef) -> TableIids { self.base.iids(table) }

    /// The iid this transaction stores `id` under in `table`.
    pub fn entity_iid(&self, table: &TableRef, id: EntityIdRef<'_>) -> Iid { id.iid_in(&self.iids(table)) }






    pub fn declare_table(&mut self, table: TableRef, columns: impl IntoIterator<Item = String>) -> Result<()> {
        let columns: Vec<_> = columns.into_iter().collect();
        let table_bytes = table.schema.capacity().checked_add(table.table.capacity()).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("Declared table size overflow"))?;
        let bytes = columns.iter().try_fold(table_bytes, |bytes, name| bytes.checked_add(name.capacity()).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("Declared schema size overflow")))?;
        let reservation = self.budget.reserve(bytes)?;
        let pending = self.tables.entry(table).or_default();
        for name in columns { pending.declared.entry(name).or_insert(LogicalType::Nothing); }
        pending.reservations.push(reservation);
        Ok(())
    }
    pub fn declare_document_types<'a>(&mut self, table: &TableRef, fields: impl IntoIterator<Item = (&'a String, &'a LogicalType)>) -> Result<()> {
        let pending = self.tables.get_mut(table).ok_or_else(|| invalid("Put schema requires an open table write"))?;
        for (name, ty) in fields {
            let existing = pending.declared.get(name);
            if existing == Some(ty) { continue; }
            let reservation = self.budget.reserve(document_type_bytes(name, ty, existing)?)?;
            let merged = existing.map_or_else(|| ty.clone(), |existing| existing.join(ty));
            pending.declared.insert(name.clone(), merged);
            pending.reservations.push(reservation);
        }
        Ok(())
    }
    pub fn record_sql_declaration(
        &mut self, table: &TableRef, fields: &[(String, LogicalType)],
    ) -> Result<()> {
        self.declare_document_types(table, fields.iter().map(|(name, ty)| (name, ty)))?;
        let pending = self.tables.get_mut(table).ok_or_else(|| invalid("SQL declaration requires an open table write"))?;
        for (name, ty) in fields {
            let old = pending.sql_declarations.get(name);
            let reservation = self.budget.reserve(document_type_bytes(name, ty, old)?)?;
            let merged = old.map_or_else(|| ty.clone(), |old| old.join(ty));
            pending.sql_declarations.insert(name.clone(), merged);
            pending.reservations.push(reservation);
        }
        Ok(())
    }

    pub fn put(&mut self, table: TableRef, document: StructFields<Value>, valid_time: Interval) -> Result<()> {
        let id = document.get("_id").ok_or_else(|| invalid("Put document has no _id"))?.entity_id()?;
        self.put_with_id(table, document, valid_time, id)
    }

    /// Stages a resolved ordered byte-table put under its original binary key.
    pub fn put_byte_key(&mut self, table: TableRef, document: StructFields<Value>, valid_time: Interval) -> Result<()> {
        let Some(Value::Binary(key)) = document.get("_id") else {
            return Err(invalid("An ordered byte-table put requires a binary _id"));
        };
        let id = EntityId::Binary(key.clone());
        self.put_with_id(table, document, valid_time, id)
    }

    fn put_with_id(&mut self, table: TableRef, document: StructFields<Value>, valid_time: Interval, id: EntityId) -> Result<()> {
        let iid = self.iids(&table).of(&id);
        self.append(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::Put(document), recency: None })
    }
    pub fn delete(&mut self, table: TableRef, id: &EntityId, valid_time: Interval) -> Result<()> {
        let iid = self.iids(&table).of(id);
        self.append(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::Delete, recency: None })
    }
    pub fn erase(&mut self, table: TableRef, id: &EntityId) -> Result<()> {
        let iid = self.iids(&table).of(id);
        self.erase_iid(&table, iid)
    }
    pub fn erase_iid(&mut self, table: &TableRef, iid: Iid) -> Result<()> {
        self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time: Interval::ALL, operation: StoredOperation::Erase, recency: None }).map(drop)
    }
    pub fn puts_metadata_unit(&self, table: &TableRef, iid: Iid, key: Option<(u8, &[u8])>) -> Result<bool> {
        let Some(pending) = self.tables.get(table) else { return Ok(false); };
        let matches_key = |stored: Option<&[u8]>| match (key, stored) {
            (None, None) => true,
            (Some((tag, payload)), Some(stored)) => stored.split_first() == Some((&tag, payload)),
            _ => false,
        };
        let mut put = false;
        for event in &pending.events {
            if event.iid != iid || !matches_key(event.entity_key.as_deref()) { continue; }
            match &event.operation {
                StoredOperation::Erase => return Ok(false),
                StoredOperation::Put(_) => put = true,
                _ => {}
            }
        }
        for PendingBatch { batch, .. } in &pending.batches {
            for row in 0..batch.len() {
                let header = batch.header(row)?;
                if header.iid != iid || !matches_key(batch.view().entity_key(row)?) { continue; }
                match header.op {
                    EventOp::Erase => return Ok(false),
                    EventOp::Put => put = true,
                    _ => {}
                }
            }
        }
        Ok(put)
    }

    pub fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> { self.append_to(&table, event) }
    /// As `append`, copying the table reference only for the table's first write.
    pub fn append_to(&mut self, table: &TableRef, mut event: StoredEvent) -> Result<()> {
        if event.entity_key.is_some() {
            return Err(invalid("The transaction event has a retired entity-key layout"));
        }
        if !crate::event_revision::matches_transaction(event.system_from.0, self.tx_key.system_time.0) {
            return Err(invalid("Transaction event has another system time"));
        }
        if event.commit_position != 0 || event.position.is_some() {
            return Err(invalid("The transaction buffer assigns commit and event positions"));
        }
        if let StoredOperation::Put(document) = &mut event.operation { document.values_mut().try_for_each(Value::admit_object_dates)?; }
        let document_bytes = match &event.operation { StoredOperation::Put(document) => Value::document_retained_bytes(document)?, _ => 0 };
        let bytes = document_bytes.checked_add(event.entity_key.as_ref().map_or(0, |key| key.len()))
            .and_then(|bytes| bytes.checked_add(4096)).and_then(|bytes| bytes.checked_add(table.schema.len())).and_then(|bytes| bytes.checked_add(table.table.len()))
            .ok_or_else(|| invalid("Transaction event size overflow"))?;
        let reservation = self.budget.reserve(bytes)?;
        if !self.tables.contains_key(table) { self.tables.insert(table.clone(), PendingTable::default()); }
        let ordinal = self.next_event_ordinal;
        let next = ordinal.checked_add(1).ok_or_else(|| invalid("Event ordinal exhausted"))?;
        event.position = Some(EventPosition { transaction: self.tx_key.tx_id, ordinal });
        let pending = self.tables.get_mut(table).ok_or_else(|| invalid("Transaction table write disappeared"))?;
        pending.events.push(event);
        pending.reservations.push(reservation);
        self.next_event_ordinal = next;
        Ok(())
    }



    pub fn append_batch(&mut self, table: &TableRef, batch: OwnedBatch) -> Result<()> {
        self.append_unpositioned_batch(table, batch, None)
    }

    /// Stages puts assembled from differing schemas, retaining their original declarations.
    pub fn append_assembled_put_batch(
        &mut self, table: &TableRef, batch: OwnedBatch, declarations: &StructFields<LogicalType>,
    ) -> Result<()> {
        self.append_unpositioned_batch(table, batch, Some(declarations))
    }

    /// Stages Arrow put documents under the headers they were resolved with, building the staged rows from both at once.
    pub fn append_put_documents(
        &mut self, table: &TableRef, documents: arrow_array::ArrayRef, headers: Vec<EventHeader>, source_bytes: Option<usize>,
    ) -> Result<()> {
        self.append_written_puts(table, headers, |headers, budget| rtdb_format::data::owned_put_batch(documents, headers, source_bytes, budget))
    }

    fn append_unpositioned_batch(
        &mut self, table: &TableRef, batch: OwnedBatch, assembled_declarations: Option<&StructFields<LogicalType>>,
    ) -> Result<()> {
        let rows = batch.batch().num_rows();
        if rows == 0 { return Ok(()); }
        if batch.batch().schema().index_of(rtdb_format::data::EVENT_POSITION_FIELD).is_ok() {
            return Err(invalid("The transaction buffer assigns Arrow event positions"));
        }
        let ordinals = self.next_ordinals(rows)?;
        let end = ordinals.end;
        let transaction = self.tx_key.tx_id;
        let positions = ordinals.map(|ordinal| EventPosition { transaction, ordinal });
        let positioned = rtdb_format::data::append_event_positions(&batch, positions, &self.budget)?;
        self.push_batch(table, IndexBatch::from_owned(positioned)?, assembled_declarations, end)
    }

    /// Writes puts with `write` from `headers` once their event positions are assigned, so the staged rows are encoded
    /// from the very headers the batch keeps.
    fn append_written_puts(
        &mut self, table: &TableRef, mut headers: Vec<EventHeader>,
        write: impl FnOnce(&[EventHeader], &Arc<MemoryBudget>) -> Result<OwnedBatch>,
    ) -> Result<()> {
        if headers.iter().any(|header| header.position.is_some()) {
            return Err(invalid("The transaction buffer assigns Arrow event positions"));
        }
        let ordinals = self.next_ordinals(headers.len())?;
        let end = ordinals.end;
        let transaction = self.tx_key.tx_id;
        for (header, ordinal) in headers.iter_mut().zip(ordinals) {
            header.position = Some(EventPosition { transaction, ordinal });
        }
        let batch = write(&headers, &self.budget)?;
        if headers.is_empty() { return Ok(()); }
        self.push_batch(table, IndexBatch::from_written_headers(batch, headers)?, None, end)
    }

    fn next_ordinals(&self, rows: usize) -> Result<std::ops::Range<u64>> {
        let start = self.next_event_ordinal;
        let rows = u64::try_from(rows).map_err(|_| invalid("Event ordinal exhausted"))?;
        let end = start.checked_add(rows).ok_or_else(|| invalid("Event ordinal exhausted"))?;
        Ok(start..end)
    }


    /// Stages a positioned batch whose event ordinals end before `end`.
    fn push_batch(
        &mut self, table: &TableRef, batch: Arc<IndexBatch>, assembled_declarations: Option<&StructFields<LogicalType>>,
        end: u64,
    ) -> Result<()> {
        if !batch.has_system_time(self.tx_key.system_time) {
            return Err(invalid("Transaction batch has another system time"));
        }
        let reservation = self.budget.reserve(table.schema.len() + table.table.len() + 4096)?;
        let pending = self.tables.get(table);
        let mut declarations = Vec::new();
        for (name, ty) in assembled_declarations.unwrap_or(batch.put_types()) {
            let existing = pending.and_then(|pending| pending.declared.get(name));
            if existing == Some(ty) { continue; }
            let reservation = self.budget.reserve(document_type_bytes(name, ty, existing)?)?;
            let merged = existing.map_or_else(|| ty.clone(), |existing| existing.join(ty));
            declarations.push((name.clone(), merged, reservation));
        }
        if pending.is_none() { self.tables.insert(table.clone(), PendingTable::default()); }
        let pending = self.tables.get_mut(table).ok_or_else(|| invalid("Transaction table write disappeared"))?;
        for (name, ty, reservation) in declarations {
            pending.declared.insert(name, ty);
            pending.reservations.push(reservation);
        }
        pending.batches.push(PendingBatch {
            preceding_events: pending.events.len(), batch,
            // Rows from differing schemas require event assembly when combined with another write.
            can_concat: assembled_declarations.is_none(),
        });
        pending.reservations.push(reservation);
        self.next_event_ordinal = end;
        Ok(())
    }

    /// The snapshot the transaction started from, without its own writes, for a statement that reads no table.
    pub fn base_snapshot(&self) -> Snapshot { self.base.clone() }
    pub fn has_pending_table(&self, table: &TableRef) -> bool { self.tables.contains_key(table) }
    /// Whether [`Self::snapshot`] contains `table`, answered without building the snapshot's transaction segments.
    pub fn contains_table(&self, table: &TableRef) -> bool { self.has_pending_table(table) || self.base.contains_table(table) }

    pub fn pending_tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    /// The column types this transaction declares or puts into one table so far.
    pub fn pending_put_types(&self, table: &TableRef) -> StructFields<LogicalType> {
        let Some(pending) = self.tables.get(table) else { return StructFields::new(); };
        let mut types = pending.declared.clone();
        let mut join = |name: &String, ty: &LogicalType| {
            let ty = types.get(name).map_or_else(|| ty.clone(), |prior| prior.join(ty));
            types.insert(name.clone(), ty);
        };
        for event in &pending.events {
            if let StoredOperation::Put(cells) = &event.operation {
                for (name, value) in cells { join(name, &value.logical_type()); }
            }
        }
        for run in &pending.batches {
            for (name, ty) in run.batch.put_types() { join(name, ty); }
        }
        types
    }
    pub fn snapshot(&self) -> Result<Snapshot> {
        let mut segments = self.segments.lock().map_err(|_| invalid("Transaction segment cache was poisoned"))?;
        for (table, pending) in &self.tables {
            self.refresh_segment(&mut segments, table, pending)?;
        }
        let current = segments.iter().map(|(table, (segment, ..))| (table.clone(), Arc::clone(segment))).collect();
        self.base.with_transaction_segments(self.tx_key, &current)
    }
    /// The transaction's own segment of one table as written so far, the reference's `OpenTx.Table`: empty for a table it has not written.
    pub fn transaction_segment(&self, table: &TableRef) -> Result<Arc<LiveTable>> {
        let Some(pending) = self.tables.get(table) else {
            return Ok(Arc::new(LiveTable::new(table.clone(), TrieConfig::default())));
        };
        let mut segments = self.segments.lock().map_err(|_| invalid("Transaction segment cache was poisoned"))?;
        self.refresh_segment(&mut segments, table, pending)
    }
    /// Appends what was written to `table` since its segment was last read.
    fn refresh_segment(
        &self, segments: &mut BTreeMap<TableRef, (Arc<LiveTable>, WritePosition, StructFields<LogicalType>)>, table: &TableRef, pending: &PendingTable,
    ) -> Result<Arc<LiveTable>> {
        let (segment, done, declared) = match segments.get(table) {
            Some((segment, done, declared)) => (Arc::clone(segment), *done, Some(declared)),
            None => (Arc::new(LiveTable::new(table.clone(), TrieConfig::default())), WritePosition::default(), None),
        };
        let position = pending.position();
        if done == position && declared == Some(&pending.declared) { return Ok(segment); }
        let segment = Arc::new(pending.append_since(done, &segment, self.tx_key.system_time, &self.budget)?);
        segments.insert(table.clone(), (Arc::clone(&segment), position, pending.declared.clone()));
        Ok(segment)
    }
    pub fn stage(mut self) -> Result<StagedWrite> {
        // The segments only served the transaction's own reads; the staged write supersedes them.
        if let Ok(segments) = self.segments.get_mut() { segments.clear(); }
        self.materialize()
    }
    fn materialize(&self) -> Result<StagedWrite> {
        let tables = self.tables.iter().map(|(table, pending)| {
            let batch = Some(pending.copy_since(WritePosition::default(), &self.budget)?);
            Ok((table.clone(), TableWrite::new(pending.declared.clone(), batch)
                .with_declarations(pending.sql_declarations.clone())))
        }).collect::<Result<_>>()?;
        StagedWrite::new(self.tx_key, self.base.tx_basis(), tables)
    }
}

fn document_type_bytes(name: &str, ty: &LogicalType, previous: Option<&LogicalType>) -> Result<usize> {
    ty.retained_bytes()?.checked_add(previous.map_or(Ok(0), LogicalType::retained_bytes)?)
        .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512))
        .and_then(|bytes| bytes.checked_mul(8)).ok_or_else(|| invalid("Declared schema size overflow"))
}

#[cfg(test)]
mod differential_tests;

#[cfg(test)]
fn test_iid(table: &TableRef, id: &EntityId) -> Iid { rtdb_testkit::keys::lineage_keys().table(table).of(id) }

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("rtdb.index/invalid-live-index", message.to_string()) }

#[cfg(test)]
#[test]
fn event_batches_build_wide_document_columns_with_bounded_scratch() {
    let memory = MemoryBudget::new(128 << 20);
    let events = (0..100).map(|id| {
        let mut doc = StructFields::from([("_id".into(), Value::I64(id))]);
        for key in 0..10 { doc.insert(format!("field_{id}_{key}"), Value::I64(id + key)); }
        StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)),
            system_from: Timestamp(1),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(doc),
            recency: None,
        }
    }).collect::<Vec<_>>();
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    assert_eq!(batch.len(), 100);
    assert_eq!(batch.put_types().len(), 1001);
    let StoredOperation::Put(doc) = batch.view().read_event(99).unwrap().operation else { panic!("Expected put"); };
    assert_eq!(doc["field_99_9"], Value::I64(108));
    assert_eq!(doc["field_0_0"], Value::Null);
}

#[cfg(test)]
#[test]
fn staged_batches_release_event_builder_scratch_before_they_enter_the_live_index() {
    let memory = MemoryBudget::new(16 << 20);
    let events = (0..1024).map(|id| StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)),
        system_from: Timestamp(1),
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])),
        recency: None,
    }).collect::<Vec<_>>();
    let batches = (0..32).map(|_| IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap()).collect::<Vec<_>>();
    assert_eq!(batches.iter().map(|batch| batch.len()).sum::<usize>(), 32_768);
    // The decoded headers stay charged with their batch; the Arrow columns and schema fit well inside 2.5 MiB without builder scratch.
    let headers = 32 * IndexBatch::header_bytes(1024).unwrap();
    assert!(memory.used_bytes() < headers + (5 << 19), "{} bytes retained", memory.used_bytes());
    let arrow = batches[0].arrow().clone();
    drop(batches);
    assert_ne!(memory.used_bytes(), 0);
    drop(arrow);
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(test)]
#[test]
fn staged_mixed_row_and_arrow_writes_keep_vector_layout_and_command_order() {
    use rtdb_types::ScalarType;

    let memory = MemoryBudget::new(16 << 20);
    let base = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(base.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    let table = TableRef::new("public", "vectors");
    let event = |id, value| StoredEvent {
        position: None,
        iid: test_iid(&table, &EntityId::Integer(id)), system_from: key.system_time, valid_time: Interval::ALL,
        origin: None, commit_position: 0, entity_key: None, recency: None,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), value)])),
    };
    let first = event(1, Value::list(vec![Value::F32(-0.0), Value::Null]));
    let middle = event(2, Value::FixedSizeList(vec![Value::F32(f32::from_bits(0x7fc0_0042)), Value::F64(-0.0), Value::Null].into()));
    let last = event(3, Value::Null);
    let StoredOperation::Put(document) = &middle.operation else { unreachable!() };
    let fields = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("v".into(), document["v"].logical_type())]);
    let arrow = owned_event_batch(std::slice::from_ref(&middle), Some(fields), true, &memory).unwrap();

    transaction.append_to(&table, first.clone()).unwrap();
    transaction.append_batch(&table, arrow).unwrap();
    transaction.append_to(&table, last.clone()).unwrap();
    let staged = transaction.stage().unwrap();
    let batch = staged.tables()[&table].batch().unwrap();
    let mut reference = [first, middle, last];
    for (ordinal, event) in reference.iter_mut().enumerate() {
        event.position = Some(EventPosition { transaction: key.tx_id, ordinal: ordinal as u64 });
    }
    let expected = owned_event_batch(&reference, Some(batch.put_types().clone()), true, &memory).unwrap();
    let ipc = |batch: &RecordBatch| rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(batch)).unwrap();
    assert_eq!(ipc(batch.arrow()), ipc(expected.batch()));
}

#[cfg(test)]
#[test]
fn staged_put_headers_are_the_headers_their_rows_decode_to() {
    use arrow_array::Int64Array;

    let memory = MemoryBudget::new(16 << 20);
    let base = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let key = TransactionKey { tx_id: rtdb_types::TxId(7), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(base.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    let table = TableRef::new("public", "docs");
    let header = |id: i64, from: i64| EventHeader {
        position: None, commit_position: 0, iid: test_iid(&table, &EntityId::Integer(id)), system_from: key.system_time,
        valid_time: Interval::new(Timestamp(from), Timestamp::MAX).unwrap(), op: EventOp::Put,
    };
    let documents = |ids: Vec<i64>| -> ArrayRef {
        let ids: ArrayRef = Arc::new(Int64Array::from(ids));
        Arc::new(StructArray::new(vec![Field::new("_id", DataType::Int64, false)].into(), vec![ids], None))
    };

    transaction.append_put_documents(&table, documents(vec![1, 2]), vec![header(1, 3), header(2, 5)], None).unwrap();
    transaction.append_put_documents(&table, documents(vec![3]), vec![header(3, 7)], None).unwrap();
    let mismatched = transaction.append_put_documents(&table, documents(vec![4, 5]), vec![header(4, 0)], None);
    assert!(mismatched.is_err(), "a header count that differs from the documents is refused");
    let positioned = EventHeader { position: Some(EventPosition { transaction: key.tx_id, ordinal: 9 }), ..header(6, 0) };
    assert!(transaction.append_put_documents(&table, documents(vec![6]), vec![positioned], None).is_err());

    let pending = &transaction.tables[&table];
    assert_eq!(pending.batches.len(), 2);
    let mut ordinals = Vec::new();
    for PendingBatch { batch, .. } in &pending.batches {
        for row in 0..batch.len() {
            let header = batch.header(row).unwrap();
            assert_eq!(header, batch.view().header(row).unwrap());
            ordinals.push(header.position.unwrap().ordinal);
        }
    }
    assert_eq!(ordinals, [0, 1, 2]);
    assert_eq!(transaction.next_event_ordinal, 3);

    let event = StoredEvent {
        position: None, origin: None, commit_position: 0,
        entity_key: None, iid: test_iid(&table, &EntityId::Integer(1)), system_from: key.system_time,
        valid_time: Interval::new(Timestamp(3), Timestamp::MAX).unwrap(),
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))])), recency: None,
    };
    let copied = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
    assert_eq!(copied.header(0).unwrap(), copied.view().header(0).unwrap());
}

#[cfg(test)]
#[test]
fn a_denied_append_keeps_the_transaction_schema_and_budget_unchanged() {
    let memory = MemoryBudget::new(1 << 20);
    let table = TableRef::new("public", "docs");
    let system_from = Timestamp(10);
    let event = StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: test_iid(&table, &EntityId::Integer(1)), system_from, valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(2))])),
        recency: None,
    };
    let batch = IndexBatch::copy_events(&[event.clone()], &StructFields::new(), &memory).unwrap();
    let first = document_type_bytes("_id", &batch.put_types()["_id"], None).unwrap();
    let budget = MemoryBudget::new(table.schema.len() + table.table.len() + 4096 + first);
    let partition = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: system_from };
    let mut transaction = TransactionBuffer::new(partition.value().snapshot(), key, Arc::clone(&budget)).unwrap();

    assert_eq!(transaction.append_batch(&table, batch.owned().clone()).unwrap_err().code, "rtdb/memory-budget-exceeded");
    assert!(transaction.tables.is_empty());
    assert_eq!(budget.used_bytes(), 0);
    transaction.append_to(&table, event).unwrap();
}

#[cfg(test)]
#[test]
fn a_denied_iid_verification_proves_nothing_and_is_not_kept() {
    let memory = MemoryBudget::new(1 << 20);
    let table = TableRef::new("public", "docs");
    let iids = rtdb_testkit::keys::lineage_keys().table(&table);
    let write = |id, system_from| {
        let event = StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: iids.of(&EntityId::Uuid(id)),
            system_from,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Uuid(id))])),
            recency: None,
        };
        TableWrite::new(StructFields::new(), Some(IndexBatch::from_events(&[event], &StructFields::new(), &memory).unwrap()))
    };
    let first_time = Timestamp(1);
    let second_time = Timestamp(2);
    let first = write([1; 16], first_time);
    let second = write([2; 16], second_time);
    let empty = LiveTable::new(table, TrieConfig::default());
    let appended = empty.append(&first, first_time).unwrap();
    assert_eq!(appended.row(0).unwrap().header().unwrap().iid, iids.of(&EntityId::Uuid([1; 16])));
    assert_ne!(appended.row(0).unwrap().header().unwrap().iid, Iid([1; 16]), "a UUID is not its own iid");
    let blocker = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
    assert!(!appended.has_canonical_entity_iids(&iids), "a verification the budget denies proves nothing");
    drop(blocker);

    let extended = appended.append(&second, second_time).unwrap();
    assert_eq!(extended.row_count(), 2);
    assert!(extended.has_canonical_entity_iids(&iids), "a denied verification is not kept");
    let blocker = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
    assert!(extended.has_canonical_entity_iids(&iids), "a proof once made is kept with its batch");
    drop(blocker);
}

#[cfg(test)]
#[test]
fn iids_are_canonical_only_under_the_lineage_and_table_they_were_derived_in() {
    let memory = MemoryBudget::new(1 << 20);
    let docs = TableRef::new("public", "docs");
    let iids = rtdb_testkit::keys::lineage_keys().table(&docs);
    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: iids.of(&EntityId::Integer(7)),
        system_from: Timestamp(1), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(7))])), recency: None,
    };
    let live = LiveTable::new(docs.clone(), TrieConfig::default())
        .append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap())), Timestamp(1))
        .unwrap();
    assert!(live.has_canonical_entity_iids(&iids));
    let other_lineage = rtdb_types::LineageKeys::derive(&[1; 32]).unwrap().table(&docs);
    assert!(!live.has_canonical_entity_iids(&other_lineage));
    let other_table = rtdb_testkit::keys::lineage_keys().table(&TableRef::new("public", "other"));
    assert!(!live.has_canonical_entity_iids(&other_table));
}

#[cfg(test)]
#[test]
fn canonical_iid_verification_reads_unsigned_execution_bits_and_active_legs() {
    let memory = MemoryBudget::new(1 << 20);
    let system_from = Timestamp(1);
    let documents = [
        (EntityId::Integer(-1), Value::U16(u16::MAX)),
        (EntityId::String("second".into()), Value::Utf8("second".into())),
    ];
    let iids = rtdb_testkit::keys::lineage_keys().table(&TableRef::new("public", "docs"));
    let events = documents.iter().map(|(id, value)| StoredEvent {
        position: None,
        origin: None, commit_position: 0, entity_key: None, iid: iids.of(id), system_from, valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), value.clone())])), recency: None,
    }).collect::<Vec<_>>();
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let after_batch = memory.used_bytes();
    assert_eq!(batch.has_canonical_iids(&iids), Some(true));
    assert_eq!(memory.used_bytes(), after_batch);
    let mut wrong = events;
    wrong[1].iid = wrong[0].iid;
    let batch = IndexBatch::copy_events(&wrong, &StructFields::new(), &memory).unwrap();
    assert_eq!(batch.has_canonical_iids(&iids), Some(false));
}

#[cfg(test)]
#[test]
fn foreign_id_aliases_cannot_attest_canonical_iids() {
    let memory = MemoryBudget::new(1 << 20);
    let ids = UnionArray::try_new(
        arrow_schema::UnionFields::try_new([0, 1], [
            Field::new("i64", DataType::Utf8, false),
            Field::new("utf8", DataType::Int64, false),
        ]).unwrap(),
        vec![0, 1].into(), Some(vec![0, 0].into()),
        vec![Arc::new(arrow_array::StringArray::from(vec!["id"])), Arc::new(arrow_array::Int64Array::from(vec![1]))],
    ).unwrap();
    let fields = vec![Field::new("_id", ids.data_type().clone(), false)].into();
    let docs = Arc::new(StructArray::try_new(fields, vec![Arc::new(ids)], None).unwrap());
    let iids = rtdb_testkit::keys::lineage_keys().table(&TableRef::new("public", "docs"));
    let headers = [EntityId::String("id".into()), EntityId::Integer(1)].map(|id| EventHeader {
        position: None,
        commit_position: 0, iid: iids.of(&id), system_from: Timestamp(1), valid_time: Interval::ALL, op: EventOp::Put,
    });
    let batch = rtdb_format::data::owned_put_batch(docs, &headers, None, &memory).unwrap();
    let batch = IndexBatch::from_owned(batch).unwrap();
    assert_eq!(batch.has_canonical_iids(&iids), None);
}

#[cfg(test)]
#[test]
fn batches_built_from_other_batches_rows_keep_the_headers_and_put_types_a_fresh_decode_gives() {
    let memory = MemoryBudget::new(8 << 20);
    let system_from = Timestamp(1);
    let event = |id: i64, deleted: bool| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)),
        system_from, valid_time: Interval::ALL,
        operation: if deleted { StoredOperation::Delete } else { StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(id)), ("balance".into(), Value::I64(id * 10)), ("note".into(), Value::Utf8(format!("n{id}"))),
        ])) },
        recency: None,
    };
    let first = IndexBatch::copy_events(&[event(1, false), event(2, true)], &StructFields::new(), &memory).unwrap();
    let second = IndexBatch::copy_events(&[event(3, false), event(4, true), event(5, false)], &StructFields::new(), &memory).unwrap();
    assert_eq!(first.arrow().schema_ref(), second.arrow().schema_ref());
    let same_as_fresh = |built: &IndexBatch| {
        let fresh = IndexBatch::new(built.arrow().clone(), &memory).unwrap();
        assert_eq!(built.arrow(), fresh.arrow());
        assert_eq!(built.headers(), fresh.headers());
        assert_eq!(built.header_charge(), fresh.header_charge());
        assert_eq!(built.put_types().iter().collect::<Vec<_>>(), fresh.put_types().iter().collect::<Vec<_>>());
        assert_eq!(built.put_field_types(), fresh.put_field_types());
        assert_eq!(built.system_times(), fresh.system_times());
    };

    let runs = [
        PendingBatch { preceding_events: 0, batch: Arc::clone(&first), can_concat: true },
        PendingBatch { preceding_events: 0, batch: Arc::clone(&second), can_concat: true },
    ];
    let merged = PendingTable::concat_runs(&runs, &memory).unwrap();
    assert_eq!(merged.len(), 5);
    same_as_fresh(merged.as_ref());

    let other = IndexBatch::copy_events(&[event(6, true), event(7, true)], &StructFields::new(), &memory).unwrap();
    assert_ne!(other.arrow().schema_ref(), first.arrow().schema_ref());
    let mismatched = IndexBatch::from_owned_rows_of(first.owned().clone(), std::iter::once(other.as_ref())).unwrap();
    same_as_fresh(mismatched.as_ref());

    let table = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: system_from };
    let staged = StagedWrite::new(key, None, BTreeMap::from([
        (table.clone(), TableWrite::new(StructFields::new(), Some(Arc::clone(&second)))),
    ])).unwrap().assign_event_origins(&memory).unwrap();
    let originated = staged.tables()[&table].batch().unwrap();
    assert!(originated.view().has_origin_column());
    same_as_fresh(originated.as_ref());
}

#[cfg(test)]
#[test]
fn pending_runs_preserve_nested_intervals_with_arrow_alignment() {
    use arrow_array::types::{IntervalDayTimeType, IntervalMonthDayNanoType};
    use arrow_array::{Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray};

    let memory = MemoryBudget::new(8 << 20);
    let runs = [1_i32, 2].map(|id| {
        let month_day = IntervalMonthDayNanoArray::from(vec![
            IntervalMonthDayNanoType::make_value(0, 0, i64::from(id)),
            IntervalMonthDayNanoType::make_value(3, 0, 0),
        ]);
        let day_time = IntervalDayTimeArray::from(vec![
            IntervalDayTimeType::make_value(0, id),
            IntervalDayTimeType::make_value(5, 0),
        ]);
        let month_day = month_day.values().inner().slice_with_length(8, 16);
        let day_time = day_time.values().inner().slice_with_length(4, 8);
        assert_eq!(month_day.as_ptr().align_offset(16), 8);
        assert_eq!(day_time.as_ptr().align_offset(8), 4);

        let month_day = IntervalMonthDayNanoArray::new(month_day.into(), None);
        let day_time = IntervalDayTimeArray::new(day_time.into(), None);
        let intervals = StructArray::from(vec![
            (Arc::new(Field::new("month_day", month_day.data_type().clone(), false)), Arc::new(month_day) as ArrayRef),
            (Arc::new(Field::new("day_time", day_time.data_type().clone(), false)), Arc::new(day_time) as ArrayRef),
        ]);
        let id = i64::from(id);
        let docs = StructArray::from(vec![
            (Arc::new(Field::new("_id", DataType::Int64, false)), Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            (Arc::new(Field::new("intervals", intervals.data_type().clone(), false)), Arc::new(intervals.clone()) as ArrayRef),
        ]);
        let header = EventHeader {
            position: None, commit_position: 0, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from: Timestamp(1),
            valid_time: Interval::ALL, op: EventOp::Put,
        };
        let batch = rtdb_format::data::owned_put_batch(Arc::new(docs), &[header], None, &memory).unwrap();
        PendingBatch { preceding_events: 0, batch: IndexBatch::from_owned(batch).unwrap(), can_concat: true }
    });
    let [first, second] = runs.each_ref().map(|run| run.batch.as_ref());
    let expected = [first.view().read_event(0).unwrap(), second.view().read_event(0).unwrap()];
    let merged = PendingTable::concat_runs(&runs, &memory).unwrap();
    let packed = IndexBatch::try_join_live_run(&[first, second]).unwrap();
    for batch in [merged, packed] {
        assert_eq!(batch.len(), expected.len());
        for (row, event) in expected.iter().enumerate() {
            assert_eq!(&batch.view().read_event(row).unwrap(), event);
        }
    }

    let reversed = OwnedBatch::interleave_distinct_rows(&[first.owned(), second.owned()], &[(1, 0), (0, 0)], &memory).unwrap();
    let reversed = IndexBatch::from_owned(reversed).unwrap();
    assert_eq!(reversed.len(), expected.len());
    assert_eq!(reversed.view().read_event(0).unwrap(), expected[1]);
    assert_eq!(reversed.view().read_event(1).unwrap(), expected[0]);
}

#[cfg(test)]
#[test]
fn repeated_appends_merge_column_types_as_a_fresh_merge_does_in_field_order() {
    use rtdb_types::ScalarType;
    let int = LogicalType::Scalar(ScalarType::I64);
    let nested = |names: [&str; 2]| LogicalType::Struct(names.into_iter().map(|name| (name.to_owned(), int.clone())).collect());
    let ab = StructFields::from([("a".to_owned(), int.clone()), ("b".to_owned(), nested(["x", "y"]))]);
    let ba = StructFields::from([("b".to_owned(), nested(["x", "y"])), ("a".to_owned(), int.clone())]);
    let ab_yx = StructFields::from([("a".to_owned(), int.clone()), ("b".to_owned(), nested(["y", "x"]))]);
    let c = StructFields::from([("c".to_owned(), LogicalType::Scalar(ScalarType::Utf8).maybe())]);
    assert!(ab == ba && !identical_types(&ab, &ba));
    assert!(ab == ab_yx && !identical_types(&ab, &ab_yx));
    let mut live = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
    let mut expected = StructFields::new();
    for types in [&ba, &ba, &ba, &ab, &ab, &ab_yx, &ab_yx, &c, &c, &c, &ba, &ba] {
        live = live.append(&TableWrite::new(types.clone(), None), Timestamp(1)).unwrap();
        expected = merge_column_types(&expected, types);
        assert!(identical_types(live.column_types(), &expected), "{:?} differs from {expected:?}", live.column_types());
    }
}

#[cfg(test)]
#[test]
fn appended_versions_keep_their_own_column_types_and_declarations_while_sharing_unchanged_ones() {
    use rtdb_types::ScalarType;
    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let a = StructFields::from([("a".to_owned(), int.clone())]);
    let ab = StructFields::from([("a".to_owned(), int.clone()), ("b".to_owned(), text.clone())]);
    let declared_b = StructFields::from([("b".to_owned(), text.clone().maybe())]);
    let declared_c = StructFields::from([("c".to_owned(), int.clone())]);
    let none = StructFields::new();
    let mut versions = vec![LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default())];
    let mut expected = vec![(StructFields::new(), StructFields::new())];
    for (types, declared) in [(&a, &none), (&a, &none), (&a, &declared_b), (&ab, &none), (&ab, &none), (&a, &declared_c), (&a, &none), (&none, &declared_b)] {
        let write = TableWrite::new(types.clone(), None).with_declarations(declared.clone());
        let previous = versions.last().unwrap();
        let next = previous.append(&write, Timestamp(1)).unwrap();
        let (column_types, declarations) = expected.last().unwrap();
        let column_types = merge_column_types(column_types, write.column_types());
        let mut declarations = declarations.clone();
        rtdb_types::add_declarations(&mut declarations, write.declared_columns());
        if identical_types(&column_types, previous.column_types()) {
            assert!(std::ptr::eq(next.column_types(), previous.column_types()));
        }
        if declared.is_empty() { assert!(std::ptr::eq(next.declared_columns(), previous.declared_columns())); }
        versions.push(next);
        expected.push((column_types, declarations));
    }
    for (live, (column_types, declarations)) in versions.iter().zip(&expected) {
        assert!(identical_types(live.column_types(), column_types), "{:?} differs from {column_types:?}", live.column_types());
        assert!(identical_types(live.declared_columns(), declarations), "{:?} differs from {declarations:?}", live.declared_columns());
    }
}

#[cfg(test)]
#[test]
fn table_write_declarations_join_the_written_types_as_declare_column_types_does() {
    use rtdb_types::ScalarType;
    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let written = StructFields::from([("b".to_owned(), LogicalType::from_legs([text.clone(), int.clone()])), ("a".to_owned(), int.clone())]);
    let declared = StructFields::from([("c".to_owned(), text.clone()), ("a".to_owned(), text.clone().maybe())]);
    for declarations in [StructFields::new(), declared] {
        let write = TableWrite::new(written.clone(), None).with_declarations(declarations.clone());
        assert!(identical_types(write.column_types(), &declare_column_types(&written, &declarations)));
        assert!(identical_types(write.declared_columns(), &declarations));
    }
}

#[cfg(test)]
mod row_column_type_tests {
    use super::*;
    use rtdb_types::{ListKind, ScalarType};

    #[test]
    fn event_schema_preserves_field_order_and_joins_rows_with_missing_or_retyped_cells() {
        let put = |document| StoredEvent {
            position: None, origin: None, entity_key: None, commit_position: 0,
            iid: Iid([1; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(document),
            recency: None,
        };
        let events = [
            put(StructFields::from([("_id".into(), Value::I64(1)), ("name".into(), Value::Utf8("a".into()))])),
            put(StructFields::from([("_id".into(), Value::I64(2)), ("name".into(), Value::Utf8("b".into()))])),
            put(StructFields::from([("name".into(), Value::Utf8("c".into())), ("_id".into(), Value::I64(3))])),
            put(StructFields::from([("_id".into(), Value::I64(4)), ("name".into(), Value::I64(5))])),
            put(StructFields::from([("_id".into(), Value::I64(5)), ("age".into(), Value::I64(6))])),
        ];
        let document_types: Vec<_> = events.iter().map(|event| {
            let StoredOperation::Put(document) = &event.operation else { panic!("expected a put"); };
            document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect()
        }).collect();
        for size in 0..=events.len() {
            assert_eq!(IndexBatch::inferred_event_put_types(&events[..size]), IndexBatch::inferred_document_put_types(&document_types[..size]));
        }
        for size in 1..=events.len() {
            let fields = IndexBatch::inferred_event_put_types(&events[..size]).unwrap();
            let expected = if size == events.len() { vec!["_id", "name", "age"] } else { vec!["_id", "name"] };
            assert_eq!(fields.keys().map(String::as_str).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn joining_each_column_once_matches_folding_documents_in_order() {
        let scalar = |scalar| LogicalType::Scalar(scalar);
        let list = |element| LogicalType::List { kind: ListKind::List, element: Box::new(element) };
        let structure = |fields: &[(&str, LogicalType)]| LogicalType::Struct(fields.iter().map(|(name, ty)| ((*name).into(), ty.clone())).collect());
        let document = |fields: &[(&str, LogicalType)]| fields.iter().map(|(name, ty)| ((*name).to_owned(), ty.clone())).collect::<StructFields<_>>();
        let documents = vec![
            document(&[("_id", scalar(ScalarType::I64)), ("a", list(scalar(ScalarType::Utf8)))]),
            document(&[("_id", scalar(ScalarType::I64)), ("b", structure(&[("x", scalar(ScalarType::Bool))]))]),
            document(&[("_id", scalar(ScalarType::Utf8)), ("a", list(structure(&[("y", scalar(ScalarType::F64))]))), ("b", scalar(ScalarType::I64))]),
            document(&[("_id", scalar(ScalarType::I64)), ("c", LogicalType::Null)]),
            document(&[("_id", scalar(ScalarType::I64)), ("b", structure(&[("x", scalar(ScalarType::I64)), ("z", list(scalar(ScalarType::Bool)))]))]),
        ];
        let folded = documents.iter().cloned().reduce(|left, right| if left == right { left } else { merge_column_types(&left, &right) });
        assert_eq!(IndexBatch::inferred_document_put_types(&documents), folded);
        assert_eq!(IndexBatch::inferred_document_put_types(&documents).unwrap().keys().map(String::as_str).collect::<Vec<_>>(), ["_id", "a", "b", "c"], "columns keep the order they were first seen");
        let LogicalType::Union(ids) = &IndexBatch::inferred_document_put_types(&documents).unwrap()["_id"] else { panic!("_id joins two types") };
        assert_eq!(ids.iter().cloned().collect::<Vec<_>>(), [scalar(ScalarType::I64), scalar(ScalarType::Utf8)]);
        assert_eq!(IndexBatch::inferred_document_put_types(&documents[..1]), Some(documents[0].clone()));
        assert_eq!(IndexBatch::inferred_document_put_types(&[]), None);
    }
}

#[cfg(test)]
mod chunk_tests {
    use super::*;
    use rtdb_types::EntityId;

    #[test]
    fn a_transaction_contains_the_tables_its_snapshot_contains() {
        let state = crate::PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let (base, pending, absent) = (TableRef::new("public", "base"), TableRef::new("public", "pending"), TableRef::new("public", "absent"));
        let put = |transaction: &mut TransactionBuffer, table: &TableRef| {
            let document = StructFields::from([("_id".into(), Value::I64(1))]);
            transaction.put(table.clone(), document, Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
        };
        let first = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(10) };
        let mut transaction = TransactionBuffer::new(state.value().snapshot(), first, MemoryBudget::new(1 << 24)).unwrap();
        put(&mut transaction, &base);
        state.apply(&transaction.stage().unwrap()).unwrap();
        let second = TransactionKey { tx_id: rtdb_types::TxId(1), system_time: Timestamp(11) };
        let mut transaction = TransactionBuffer::new(state.value().snapshot(), second, MemoryBudget::new(1 << 24)).unwrap();
        put(&mut transaction, &pending);
        let snapshot = transaction.snapshot().unwrap();
        for table in [&base, &pending, &absent] {
            assert_eq!(transaction.contains_table(table), snapshot.contains_table(table), "{table:?}");
        }
        assert!(transaction.contains_table(&base) && transaction.contains_table(&pending) && !transaction.contains_table(&absent));
    }

    #[test]
    fn locating_some_iids_of_a_leaf_keeps_exactly_their_rows_in_leaf_order() {
        let state = crate::PartitionState::empty(TrieConfig::new(4, 32).unwrap(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        for round in 0..4i64 {
            let key = TransactionKey { tx_id: rtdb_types::TxId(round), system_time: Timestamp(10 + round) };
            let mut transaction = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
            for id in (0..120i64).filter(|id| (id + round) % 3 != 0) {
                let from = Timestamp(100 * round + id % 7);
                let document = StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::I64(round))]);
                transaction.put(table.clone(), document, Interval::new(from, Timestamp::MAX).unwrap()).unwrap();
            }
            state.apply(&transaction.stage().unwrap()).unwrap();
        }
        let snapshot = state.value().snapshot();
        let segment = snapshot.iter_segments(&table).next().unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let (mut leaves, mut pending) = (0, 0);
        segment.trie().try_visit_leaves(|leaf| -> Result<()> {
            leaves += 1;
            if leaf.sorted_rows(segment.as_ref())?.len() != leaf.len() { return Err(invalid("A leaf's sorted rows must cover it")); }
            let all = segment.located_rows_in(leaf, &memory)?;
            let iids: Vec<Iid> = all.headers.iter().map(|header| header.iid).collect();
            let history = |iid: Iid| -> Result<Vec<((u32, u32), EventHeader)>> {
                let (rows, range) = segment.iid_rows(iid, None)?;
                let rows = rows.expect("a stored IID has a leaf");
                Ok(range.map(|row| (rows.located[row], rows.headers[row])).collect())
            };
            let expected = |iid: Iid| -> Vec<((u32, u32), EventHeader)> {
                all.located.iter().copied().zip(all.headers.iter().copied()).filter(|(_, header)| header.iid == iid).collect()
            };
            for &iid in &iids { assert_eq!(history(iid)?, expected(iid), "located afresh"); }
            segment.located_rows(leaf)?;
            for &iid in &iids { assert_eq!(history(iid)?, expected(iid), "located by the snapshot's cache"); }
            if !leaf.pending().is_empty() && iids.windows(2).any(|pair| pair[0] == pair[1]) { pending += 1; }
            let selections = [
                std::collections::BTreeSet::new(),
                iids.iter().copied().take(1).collect(),
                iids.iter().copied().step_by(3).collect(),
                iids.iter().copied().chain([Iid([0; 16]), Iid([0xff; 16])]).collect(),
            ];
            for selected in selections {
                let some = segment.located_rows_of(leaf, &selected, &memory)?;
                let expected: Vec<_> = all.located.iter().zip(&all.headers).filter(|(_, header)| selected.contains(&header.iid)).collect();
                let got: Vec<_> = some.located.iter().zip(&some.headers).collect();
                assert_eq!(got, expected);
            }
            Ok(())
        }).unwrap();
        assert!(leaves > 1 && pending > 0, "the table must span several leaves, some logging further versions of an entity: {leaves} leaves, {pending} logging");
        assert_eq!(memory.used_bytes(), 0);
    }



    #[test]
    fn a_transaction_segment_holds_the_tables_writes_so_far_and_is_the_one_the_snapshot_reads() {
        let memory = MemoryBudget::new(32 << 20);
        let state = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(1) };
        let mut transaction = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory)).unwrap();
        let put = |transaction: &mut TransactionBuffer, id: i64| transaction
            .put(table.clone(), StructFields::from([("_id".into(), Value::I64(id))]), Interval::ALL).unwrap();

        let unwritten = transaction.transaction_segment(&table).unwrap();
        assert_eq!((unwritten.table(), unwritten.row_count()), (&table, 0));
        assert!(!transaction.has_pending_table(&table), "reading an unwritten table's segment writes nothing");

        put(&mut transaction, 1);
        put(&mut transaction, 2);
        let segment = transaction.transaction_segment(&table).unwrap();
        assert_eq!(segment.row_count(), 2);
        assert_eq!(segment.row(1).unwrap().event().unwrap().operation, StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(2))])));
        assert!(Arc::ptr_eq(&segment, &transaction.snapshot().unwrap().segments(&table)[0]), "the snapshot reuses the segment read since nothing was written");

        put(&mut transaction, 3);
        assert_eq!(transaction.transaction_segment(&table).unwrap().row_count(), 3);
        assert_eq!(transaction.snapshot().unwrap().segments(&table)[0].row_count(), 3);
    }

    #[test]
    fn an_incremental_snapshot_appends_the_runs_written_since_its_last_read_as_one_chunk() {
        let memory = MemoryBudget::new(32 << 20);
        let state = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(1) };
        let mut transaction = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory)).unwrap();
        let event = |id: u8| StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: test_iid(&table, &EntityId::Integer(i64::from(id))),
            system_from: key.system_time,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("payload".into(), Value::Binary(vec![id; if id < 3 { 1 } else { 1 << 18 }])),
            ])),
            recency: None,
        };
        let append = |transaction: &mut TransactionBuffer, ids: std::ops::Range<u8>| {
            let events = ids.map(&event).collect::<Vec<_>>();
            let batch = owned_event_batch(&events, Some(StructFields::from([
                ("_id".into(), Value::I64(0).logical_type()),
                ("payload".into(), Value::Binary(Vec::new()).logical_type()),
            ])), true, &memory).unwrap();
            transaction.append_batch(&table, batch).unwrap();
        };

        append(&mut transaction, 0..2);
        drop(transaction.snapshot().unwrap());
        append(&mut transaction, 2..3);
        let previous = transaction.snapshot().unwrap().segments(&table).remove(0);
        assert_eq!(previous.batches().map(|batch| batch.len()).collect::<Vec<_>>(), [2, 1]);
        let proof = previous.row_lineage().proof();
        append(&mut transaction, 3..4);
        append(&mut transaction, 4..5);

        let denied = memory.reserve(memory.available_bytes()).unwrap();
        assert_eq!(transaction.snapshot().err().unwrap().code, "rtdb/memory-budget-exceeded");
        drop(denied);

        let current = transaction.snapshot().unwrap().segments(&table).remove(0);

        assert_eq!(current.batches().map(|batch| batch.len()).collect::<Vec<_>>(), [2, 1, 2]);
        assert_eq!(current.row_count(), 5);
        assert!(proof.is_prefix_of(current.row_lineage()));
        assert_eq!(previous.row_count(), 3);
        assert_eq!(previous.locate(2).unwrap(), (1, 0));
        for id in 0..5u8 {
            let mut expected = event(id);
            expected.position = Some(EventPosition { transaction: key.tx_id, ordinal: u64::from(id) });
            let row = u32::from(id);
            let at = match row { 0 | 1 => (0, row), 2 => (1, 0), _ => (2, row - 3) };
            assert_eq!(current.locate(row).unwrap(), at);
            assert_eq!(current.header(row).unwrap(), expected.header());
            assert_eq!(current.row(row).unwrap().event().unwrap(), expected);
            if row < previous.row_count() {
                assert_eq!(previous.header(row).unwrap(), current.header(row).unwrap());
                assert_eq!(previous.locate(row).unwrap(), at);
            }
        }
        assert!(!state.open_snapshot(None).contains_table(&table));
        let staged = transaction.stage().unwrap();
        let staged_batch = staged.tables()[&table].batch().unwrap();
        assert_eq!(staged_batch.len(), 5);
        for row in 0..5u32 { assert_eq!(staged_batch.header(row as usize).unwrap(), current.header(row).unwrap()); }
        state.apply(&staged).unwrap();
        assert_eq!(state.open_snapshot(Some(key.tx_id)).segments(&table)[0].row_count(), 5);

        let row = current.row(4).unwrap();
        drop((state, staged, current, previous));
        assert!(memory.used_bytes() > 0);
        assert_eq!(row.event().unwrap().operation, event(4).operation);
        drop(row);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_table_written_a_row_per_transaction_grows_its_relation_with_stable_row_addresses() {
        let memory = MemoryBudget::new(128 << 20);
        let table = TableRef::new("public", "docs");
        let mut live = LiveTable::new(table, TrieConfig::default());
        let mut snapshot = None;
        for id in 0..10_000i64 {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from: Timestamp(id), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::F64(id as f64))])), recency: None };
            live = live.append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap())), Timestamp(id)).unwrap();
            if id == 1023 { snapshot = Some(live.clone()); }
        }
        let snapshot = snapshot.unwrap();
        assert_eq!(snapshot.row_count(), 1024);
        assert_eq!(snapshot.relation().len(), 1024);
        assert_eq!(live.row_count(), 10_000);
        assert_eq!(live.relation().len(), 10_000);
        for id in [0u32, 1, 1023, 1024, 8191, 8192, 9999] {
            assert_eq!(live.locate(id).unwrap(), (id, 0));
            assert_eq!(live.row(id).unwrap().header().unwrap().system_from, Timestamp(i64::from(id)));
            if id < snapshot.row_count() {
                assert_eq!(snapshot.locate(id).unwrap(), (id, 0));
                assert!(Arc::ptr_eq(snapshot.batch_at((id, 0)).unwrap().0, live.batch_at((id, 0)).unwrap().0));
            }
        }
    }

    fn put(id: i64, memory: &Arc<MemoryBudget>) -> TableWrite {
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
        TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap()))
    }

    #[test]
    fn a_tables_own_erase_masks_its_earlier_versions_and_keeps_later_ones() {
        let memory = MemoryBudget::new(1 << 24);
        let docs = TableRef::new("public", "docs");
        let iid = test_iid(&docs, &EntityId::Integer(1));
        let event = |at: i64, operation| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(at), valid_time: Interval::ALL, operation, recency: None };
        let put = || StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))]));
        let mut live = LiveTable::new(docs.clone(), TrieConfig::default());
        for (at, written) in [(1, event(1, put())), (2, event(2, StoredOperation::Erase)), (3, event(3, put()))] {
            live = live.append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[written], &StructFields::new(), &memory).unwrap())), Timestamp(at)).unwrap();
        }
        let mark = |at: i64| rtdb_index_mask::EraseMark { time: Timestamp(at), ordinal: 0 };
        assert_eq!(live.erases().unwrap(), vec![(iid, mark(2))]);
        let mut erased = rtdb_index_mask::LineageErasures::default();
        erased.add(&rtdb_index_mask::ErasedSubjects { t_e: Timestamp(2), tables: BTreeMap::from([(docs.clone(), BTreeMap::from([(iid, 0)]))]) });
        let masked = live.masking_erased(erased.table(&docs).unwrap(), &memory).unwrap().expect("the put before the erase is masked");
        assert_eq!(masked.erases().unwrap(), vec![(iid, mark(1)), (iid, mark(2))], "the version after the erase is new data");
    }

    #[test]
    fn relation_batches_of_a_column_written_at_several_widths_stay_within_their_charge() {
        let memory = MemoryBudget::new(1 << 28);
        let mut live = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
        for tx in 0..128i64 {
            let events = (tx * 64..tx * 64 + 64).map(|n| {
                let id = match (n - tx * 64) % 3 { 0 => Value::I16(n as i16), 1 => Value::I32(n as i32), _ => Value::I64(n) };
                StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(n)), system_from: Timestamp(tx), valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([("_id".into(), id), ("sku".into(), Value::Utf8(format!("sku-{n}")))])), recency: None }
            }).collect::<Vec<_>>();
            live = live.append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap())), Timestamp(tx)).unwrap();
        }
        assert_eq!(live.relation().len(), 128);
        assert_eq!(live.row_count, 8192);
        drop(live);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_snapshot_locates_a_leaf_once_and_a_later_append_relocates_it() {
        let memory = MemoryBudget::new(1 << 26);
        let mut live = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
        for id in 0..3 { live = live.append(&put(id, &memory), Timestamp(id)).unwrap(); }
        let leaf = live.trie().leaves()[0];
        let located = live.located_rows(leaf).unwrap();
        assert!(Arc::ptr_eq(&located, &live.located_rows(leaf).unwrap()));
        assert_eq!(located.headers.iter().map(|header| header.system_from).collect::<OrderedSet<_>>(), (0..3).map(Timestamp).collect());
        let appended = live.append(&put(3, &memory), Timestamp(3)).unwrap();
        assert_eq!(appended.relation().len(), 4);
        for id in 0..3 {
            let iid = test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(i64::from(id)));
            assert_eq!(live.iid(id).unwrap(), iid);
            assert_eq!(appended.iid(id).unwrap(), iid);
            assert_eq!(appended.header_at(appended.locate(id).unwrap()).unwrap(), live.header(id).unwrap());
        }
        let relocated = appended.located_rows(appended.trie().leaves()[0]).unwrap();
        assert!(!Arc::ptr_eq(&located, &relocated));
        assert_eq!(relocated.headers.len(), 4);
        for (at, header) in relocated.located.iter().zip(&relocated.headers) { assert_eq!(appended.header_at(*at).unwrap(), *header); }
        drop((located, relocated, live, appended));
        assert_eq!(memory.used_bytes(), 0, "located rows are released with the table that holds them");
    }

    #[test]
    fn live_relation_packs_single_row_writes_with_long_string_ids() {
        let memory = MemoryBudget::new(1 << 26);
        let table = TableRef::new("public", "keys");
        let mut live = LiveIndex::new(None, TrieConfig::default());
        let mut saved = None;
        for id in 0..1000i64 {
            let key = format!("{id:032x}/0");
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&table, &EntityId::String(key.clone())), system_from: Timestamp(id), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Utf8(key))])), recency: None };
            let batch = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
            let write = TableWrite::new(StructFields::new(), Some(batch));
            let transaction = TransactionKey { tx_id: rtdb_types::TxId(id), system_time: Timestamp(id) };
            let staged = StagedWrite::new(transaction, live.latest_completed_tx(), BTreeMap::from([(table.clone(), write)])).unwrap();
            live = live.apply(&staged).unwrap_or_else(|error| panic!("row {id}: {error:?}"));
            if id == 99 { saved = Some(live.clone()); }
        }
        let rows = &live.tables()[&table];
        assert_eq!(rows.row_count(), 1000);
        assert!(rows.relation().len() <= 14);
        let sizes = rows.relation().iter().map(|(_, batch)| batch.len()).collect::<Vec<_>>();
        assert_eq!(sizes, [[128; 7].as_slice(), &[64], &[8; 5]].concat());
        assert_eq!(rows.relation().starts(), rows.relation().iter().map(|(start, _)| *start).collect::<Vec<_>>().as_slice());
        assert!(live.live_batch_bytes() < 4_096 * 1000);
        for id in 0..1000u32 {
            assert_eq!(rows.header(id).unwrap().system_from, Timestamp(i64::from(id)));
        }
        let saved = saved.unwrap();
        let prior = &saved.tables()[&table];
        assert_eq!(prior.row_count(), 100);
        assert_eq!(prior.relation().starts(), prior.relation().iter().map(|(start, _)| *start).collect::<Vec<_>>().as_slice());
        for id in 0..100u32 {
            assert_eq!(prior.header(id).unwrap(), rows.header(id).unwrap());
        }
        drop(saved);
        assert_eq!(live.live_batch_bytes(), memory.used_bytes() as u64);
        let head = live.latest_completed_tx().unwrap();
        assert_eq!(live.seal().absorb(head).unwrap().live_batch_bytes(), 0);
    }

    #[test]
    fn batches_staged_with_their_written_headers_match_a_fresh_decode_and_the_batch_path() {
        let memory = MemoryBudget::new(16 << 20);
        let system_from = Timestamp(7);
        let events = (0..6i64).map(|id| {
            let operation = match id % 3 {
                0 => StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::Utf8(format!("v{id}")))])),
                1 => StoredOperation::Delete,
                _ => StoredOperation::Erase,
            };
            let valid_time = if matches!(operation, StoredOperation::Erase) || id % 2 == 0 { Interval::ALL } else { Interval::new(Timestamp(id), Timestamp(100)).unwrap() };
            StoredEvent {
                position: Some(EventPosition { transaction: rtdb_types::TxId(3), ordinal: id as u64 }),
                origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from,
                valid_time, operation, recency: None,
            }
        }).collect::<Vec<_>>();
        let fresh = |batch: &IndexBatch| IndexBatch::new(batch.arrow().clone(), &memory).unwrap();
        for batch in [
            IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap(),
            IndexBatch::from_events(&events, &StructFields::new(), &memory).unwrap(),
        ] {
            let decoded = fresh(batch.as_ref());
            assert_eq!(batch.headers(), decoded.headers());
            assert_eq!(batch.header_charge(), decoded.header_charge());
            assert_eq!(batch.system_times(), decoded.system_times());
            assert_eq!(batch.put_field_types(), decoded.put_field_types());
        }

        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: system_from };
        let partition = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let documents = |ids: std::ops::Range<i64>| -> arrow_array::ArrayRef {
            let ids = arrow_array::Int64Array::from_iter_values(ids);
            Arc::new(StructArray::try_new(vec![Field::new("_id", DataType::Int64, false)].into(), vec![Arc::new(ids) as ArrayRef], None).unwrap())
        };
        let headers = |ids: std::ops::Range<i64>| ids.map(|id| EventHeader {
            position: None, commit_position: 0, iid: test_iid(&table, &EntityId::Integer(id)), system_from,
            valid_time: Interval::new(Timestamp(id), Timestamp::MAX).unwrap(), op: EventOp::Put,
        }).collect::<Vec<_>>();
        let mut written = TransactionBuffer::new(partition.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        let mut decoded = TransactionBuffer::new(partition.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        for ids in [0..3, 3..4] {
            written.append_put_documents(&table, documents(ids.clone()), headers(ids.clone()), None).unwrap();
            let batch = rtdb_format::data::owned_put_batch(documents(ids.clone()), &headers(ids), None, &memory).unwrap();
            decoded.append_batch(&table, batch).unwrap();
        }
        let (written, decoded) = (written.stage().unwrap(), decoded.stage().unwrap());
        let (written, decoded) = (written.tables()[&table].batch().unwrap(), decoded.tables()[&table].batch().unwrap());
        assert_eq!(written.arrow(), decoded.arrow());
        assert_eq!(written.headers(), decoded.headers());
        assert_eq!(written.headers(), fresh(written.as_ref()).headers());
        assert_eq!(written.headers().iter().map(|header| header.position.unwrap().ordinal).collect::<Vec<_>>(), [0, 1, 2, 3]);
    }
}

#[cfg(test)]
mod cut_tests {
    use super::*;

    fn put(live: &LiveIndex, table: &TableRef, id: i64, memory: &Arc<MemoryBudget>) -> LiveIndex {
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(table, &EntityId::Integer(id)),
            system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
        let batch = IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap();
        let key = TransactionKey { tx_id: rtdb_types::TxId(id), system_time: Timestamp(id) };
        let staged = StagedWrite::new(key, live.latest_completed_tx(), BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
        live.apply(&staged).unwrap()
    }

    fn key(id: i64) -> TransactionKey { TransactionKey { tx_id: rtdb_types::TxId(id), system_time: Timestamp(id) } }

    #[test]
    fn a_flush_cut_freezes_one_segment_and_absorb_drops_exactly_its_rows() {
        let memory = MemoryBudget::new(1 << 24);
        let (docs, other) = (TableRef::new("public", "docs"), TableRef::new("public", "other"));
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs, 1, &memory), &other, 2, &memory);
        let sealed = put(&live.seal(), &docs, 3, &memory);
        assert_eq!(sealed.last_writes(), &BTreeMap::from([(docs.clone(), key(3)), (other.clone(), key(2))]));
        assert_eq!(sealed.batch_times().keys().copied().collect::<Vec<_>>(), [1, 2, 3]);

        assert_eq!(sealed.tables_through(rtdb_types::TxId(2)), [docs.clone(), other.clone()].into());
        assert_eq!(sealed.tables_through(rtdb_types::TxId(0)), Default::default());

        let frozen = sealed.freeze(key(2)).unwrap();
        assert_eq!(frozen.tables().map(|(table, _)| table.clone()).collect::<Vec<_>>(), [docs.clone(), other.clone()]);
        assert!(sealed.freeze(key(1)).is_err(), "a cut inside a segment is refused");

        let absorbed = sealed.absorb(frozen.hi()).unwrap();
        assert_eq!(absorbed.flushed(), Some(key(2)));
        assert_eq!(absorbed.row_count(), 1);
        assert_eq!(absorbed.last_writes(), &BTreeMap::from([(docs.clone(), key(3))]));
        assert_eq!(absorbed.batch_times().keys().copied().collect::<Vec<_>>(), [3]);
        assert_eq!(absorbed.point(&docs, test_iid(&docs, &EntityId::Integer(1)), &memory).unwrap(), Vec::new());
        assert_eq!(absorbed.point(&docs, test_iid(&docs, &EntityId::Integer(3)), &memory).unwrap().len(), 1);
    }
}

#[cfg(test)]
#[test]
fn a_live_table_holding_an_erase_says_so_and_one_without_does_not() {
    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let fields = StructFields::from([("v".into(), Value::I64(7).logical_type().maybe())]);
    let live_of = |operations: Vec<StoredOperation>| {
        let events: Vec<_> = operations.into_iter().enumerate().map(|(index, operation)| StoredEvent {
            position: Some(EventPosition { transaction: rtdb_types::TxId(1), ordinal: index as u64 }),
            origin: None, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(1), commit_position: 0,
            valid_time: Interval::ALL, operation, recency: None,
        }).collect();
        let batch = IndexBatch::new(rtdb_format::data::copy_event_batch(&events, Some(fields.clone()), None).unwrap(), &memory).unwrap();
        LiveTable::new(table.clone(), TrieConfig::default()).append(&TableWrite::new(fields.clone(), Some(batch)), Timestamp(1)).unwrap()
    };
    let put = || StoredOperation::Put(StructFields::from([("v".into(), Value::I64(7))]));
    assert!(!live_of(vec![put(), StoredOperation::Delete]).holds_erase().unwrap());
    assert!(live_of(vec![put(), StoredOperation::Erase]).holds_erase().unwrap());
}
