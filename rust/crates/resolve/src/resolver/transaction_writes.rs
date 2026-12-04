use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::DataType;
use rtdb_columnar::{EntityIdRef, OwnedBatch};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::snapshot::Snapshot;
use rtdb_fold::live::TransactionBuffer;
use rtdb_types::{Anomaly, EventHeader, EventOp, Iid, Interval, Result, StructFields, TableRef, Timestamp, TransactionKey};

use super::{
    ResolveContext, alternating_document_run, check_table, check_writer_table, interval,
    mutation_column, mutation_document, mutation_document_run, mutation_layout_batch,
    mutation_put_batch, mutation_run_batch,
};

pub(super) struct TransactionWrites<'a> {
    pub(super) buffer: TransactionBuffer<Snapshot>,
    context: &'a ResolveContext,
}

impl<'a> TransactionWrites<'a> {
    pub(super) fn new(buffer: TransactionBuffer<Snapshot>, context: &'a ResolveContext) -> Self {
        Self { buffer, context }
    }

    pub(super) fn tx_key(&self) -> TransactionKey { self.buffer.tx_key() }

    /// The iids of `table` in the database this transaction writes.
    pub(super) fn iids(&self, table: &TableRef) -> rtdb_types::TableIids { self.buffer.iids(table) }

    pub(super) fn snapshot(&self) -> Result<Snapshot> { self.buffer.snapshot() }

    pub(super) fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> {
        self.context.check_cancelled()?;
        check_writer_table(&table)?;
        self.buffer.append(table, event)
    }

    /// Stages a source's Arrow documents in their input order under this transaction's system time.
    pub(super) fn append_arrow_puts(
        &mut self, table: &TableRef, documents: arrow_array::ArrayRef, headers: &[EventHeader],
    ) -> Result<()> {
        self.context.check_cancelled()?;
        check_writer_table(table)?;
        let batch = rtdb_format::data::owned_put_batch(documents, headers, None, &self.context.memory)?;
        self.buffer.append_batch(table, batch)
    }

    /// Stages one bounded page of source deletes under this transaction's system time.
    /// The ID iterator must produce the same identities when retried.
    pub(super) fn append_arrow_deletes<'b>(
        &mut self, table: &TableRef, ids: impl ExactSizeIterator<Item = Result<EntityIdRef<'b>>> + Clone,
    ) -> Result<()> {
        let table_iids = self.buffer.iids(table);
        let iids = ids.map(move |id| id.map(|id| id.iid_in(&table_iids)));
        if iids.len() == 0 { return Ok(()); }
        let system_from = self.tx_key().system_time;
        let mut checked_rows = 0;
        if let Ok(valid_time) = Interval::new(system_from, Timestamp::MAX)
            && check_writer_table(table).is_ok()
        {
            let iids = iids.clone().map(|iid| {
                let iid = iid?;
                self.context.check_cancelled()?;
                checked_rows += 1;
                Ok(iid)
            });
            let batch = rtdb_format::data::owned_delete_batch(iids, system_from, valid_time, &self.context.memory);
            if batch.and_then(|batch| self.buffer.append_batch(table, batch)).is_ok() {
                return Ok(());
            }
        }
        // Batch admission leaves positions untouched on failure. Keep the cancellation checks
        // the prefix already passed so a later cancelled row cannot mask an earlier append error.
        for (row, iid) in iids.enumerate() {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
                iid: iid?, system_from, valid_time: Interval::new(system_from, Timestamp::MAX)?,
                operation: StoredOperation::Delete, recency: None };
            if row < checked_rows {
                self.buffer.append_to(table, event)?;
            } else {
                self.append(table.clone(), event)?;
            }
        }
        Ok(())
    }

    pub(super) fn declare_table(&mut self, table: TableRef, columns: impl IntoIterator<Item = String>) -> Result<()> { check_table(&table)?; self.buffer.declare_table(table, columns) }

    pub(super) fn stage_mutation_puts(&mut self, table: &TableRef, page: &OwnedBatch, system_time: Timestamp) -> Result<()> {
        let batch = page.batch();
        if batch.num_rows() == 0 { return Ok(()); }
        let memory = &self.context.memory;
        if let Some(put) = mutation_put_batch(page, system_time, memory)? { return self.buffer.append_batch(table, put); }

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
            return self.buffer.append_assembled_put_batch(table, put, &declarations);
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
                self.buffer.append_batch(table, batch)?;
                start = gathered_end;
                continue;
            }
            for row in start..end {
                let header = read_header(row)?;
                let (document, index) = mutation_document(documents.as_ref(), row).expect("A document run has a struct at every position");
                let content = document.slice(index, 1);
                let batch = rtdb_format::data::funded_put_batch(Arc::new(content), &[header], memory)?;
                self.buffer.append_batch(table, batch)?;
            }
            start = end;
        }
        Ok(())
    }

    pub(super) fn try_stage_control_put(
        &mut self, table: &TableRef, iid: Iid, valid_time: Interval, document: ArrayRef,
    ) -> bool {
        let header = EventHeader {
            position: None, commit_position: 0, iid, system_from: self.tx_key().system_time, valid_time, op: EventOp::Put,
        };
        rtdb_format::data::funded_put_batch(document, &[header], &self.context.memory)
            .and_then(|batch| self.buffer.append_assembled_put_batch(table, batch, &StructFields::new()))
            .is_ok()
    }
}
