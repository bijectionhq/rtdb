use arrow_array::ArrayRef;
use rtdb_columnar::EntityIdRef;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_value::{error::{Anomaly, Result}, time::{EventHeader, EventOp, Interval}, id::{EntityId, Iid, TableRef}, ordered::StructFields, timestamp::Timestamp, position::TransactionKey, value::Value};
use rtdb_value::id::RowIids;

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
    pub(super) fn iids(&self, table: &TableRef) -> rtdb_value::id::TableIids { self.buffer.iids(table) }

    /// How `table`'s rows are keyed in the database this transaction writes, under the placement class this
    /// transaction declares for it or its base holds (SHARD-v1 §7).
    pub(super) fn row_iids(&self, table: &TableRef) -> RowIids { RowIids::new(self.buffer.iids(table), self.buffer.placement(table)) }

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
        let batch = rtdb_format::batch::owned_put_batch(documents, headers, None, &self.context.memory)?;
        self.buffer.append_batch(table, batch)
    }

    /// Stages one bounded page of source deletes under this transaction's system time.
    /// The ID iterator must produce the same identities when retried.
    /// A delete by id alone of a table placed by another column names no locality value and is refused
    /// [`crate::errors::PLACEMENT_LOCALITY`], as the transaction buffer refuses it.
    pub(super) fn append_arrow_deletes<'b>(
        &mut self, table: &TableRef, ids: impl ExactSizeIterator<Item = Result<EntityIdRef<'b>>> + Clone,
    ) -> Result<()> {
        let rows = self.row_iids(table);
        let iids = ids.map(move |id| id.and_then(|id| document_iid(&rows, id, |_| Ok(None))));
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
            let batch = rtdb_format::batch::owned_delete_batch(iids, system_from, valid_time, &self.context.memory);
            if batch.and_then(|batch| self.buffer.append_batch(table, batch)).is_ok() {
                return Ok(());
            }
        }
        // Batch admission leaves positions untouched on failure. Keep the cancellation checks
        // the prefix already passed so a later cancelled row cannot mask an earlier append error.
        for (row, iid) in iids.enumerate() {
            let event = StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None,
                iid: iid?, system_from, valid_time: Interval::new(system_from, Timestamp::MAX)?,
                operation: StoredOperation::DELETE, recency: None };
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
        rtdb_format::batch::funded_put_batch(document, &[header], &self.context.memory)
            .and_then(|batch| self.buffer.append_assembled_put_batch(table, batch, &StructFields::new()))
            .is_ok()
    }
}

/// The iid `rows` keys the row whose `_id` is `id` under (SHARD-v1 §7): its iid at `Home`, the placed iid of `id` in a
/// table placed by id, and in a table placed by another column the iid at the place of the locality value `locality`
/// reads from the row's document, `None` where the document has none.
/// Refuses [`crate::errors::PLACEMENT_LOCALITY`] for a locality value that is absent, null or of a type no id takes.
pub(super) fn document_iid(rows: &RowIids, id: EntityIdRef<'_>, locality: impl FnOnce(&str) -> Result<Option<Value>>) -> Result<Iid> {
    if rows.class().is_home() { return Ok(id.iid_in(rows.table_iids())); }
    let id = id.into_owned();
    let locality = match rows.locality_column() {
        Some(column) => Some(locality_value(rows.table_iids().table(), column, locality(column)?)?),
        None => None,
    };
    rows.of(&id, locality.as_ref()).ok_or_else(|| Anomaly::from_code(crate::errors::LOCALITY_UNKEYED, "A placed row's iid was keyed without its locality value"))
}

/// The locality value `value`, read from `table`'s locality column `column`, places a row at, as the writer keys it:
/// refuses [`crate::errors::PLACEMENT_LOCALITY`] for a value that is absent, null or of a type no id takes.
pub(super) fn locality_value(table: &TableRef, column: &str, value: Option<Value>) -> Result<EntityId> {
    let value = value.filter(|value| !matches!(value, Value::Null | Value::Undefined))
        .ok_or_else(|| Anomaly::from_code(crate::errors::PLACEMENT_LOCALITY, format!("A write to {table} needs its locality column {column}")))?;
    value.owned_entity_id().map_err(|_| Anomaly::from_code(crate::errors::PLACEMENT_LOCALITY,
        format!("The locality column {column} of {table} holds a value no id takes")))
}
