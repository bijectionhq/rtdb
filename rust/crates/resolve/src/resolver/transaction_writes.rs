use std::sync::Arc;

use arrow_array::ArrayRef;
use rtdb_columnar::{EntityIdRef, OwnedBatch};
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval}, id::{Iid, TableRef}, ordered::StructFields, timestamp::Timestamp, position::TransactionKey};

use super::{ResolveContext, check_table, check_writer_table};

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
    pub(super) fn iids(&self, table: &TableRef) -> rtdb_keys::lineage::TableIids { self.buffer.iids(table) }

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
