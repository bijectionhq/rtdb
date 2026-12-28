use rtdb_columnar::EntityIdRef;
use rtdb_format::event::StoredEvent;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_tx::transact::RecordRoom;
use rtdb_storage_encoding::{id::Iid, position::TransactionKey};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value}};
use rtdb_storage_encoding::id::RowIids;

use super::{ResolveContext, check_table, check_writer_table};

#[path = "transaction_writes_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_writes_step;
use transaction_writes_step::{self as step, LocalityRefusal, Placing};

pub(super) struct TransactionWrites<'a> {
    pub(super) buffer: TransactionBuffer<Snapshot>,
    /// What the record of the transaction may still take.
    pub(super) room: RecordRoom,
    context: &'a ResolveContext,
}

impl<'a> TransactionWrites<'a> {
    pub(super) fn new(buffer: TransactionBuffer<Snapshot>, room: RecordRoom, context: &'a ResolveContext) -> Self {
        Self { buffer, room, context }
    }

    pub(super) fn tx_key(&self) -> TransactionKey { self.buffer.tx_key() }

    /// The iids of `table` in the database this transaction writes.
    pub(super) fn iids(&self, table: &TableRef) -> rtdb_storage_encoding::id::TableIids { self.buffer.iids(table) }

    /// How `table`'s rows are keyed in the database this transaction writes, under the placement class this
    /// transaction declares for it or its base holds (SHARD-v1 §7).
    pub(super) fn row_iids(&self, table: &TableRef) -> RowIids { RowIids::new(self.buffer.iids(table), self.buffer.placement(table)) }

    pub(super) fn snapshot(&self) -> Result<Snapshot> { self.buffer.snapshot() }

    pub(super) fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> {
        self.context.check_cancelled()?;
        check_writer_table(&table)?;
        self.buffer.append(table, event)
    }

    pub(super) fn declare_table(&mut self, table: TableRef, columns: impl IntoIterator<Item = String>) -> Result<()> { check_table(&table)?; self.buffer.declare_table(table, columns) }
}

/// The iid `rows` keys the row whose `_id` is `id` under (SHARD-v1 §7): its iid at `Home`, the placed iid of `id` in a
/// table placed by id, and in a table placed by another column the iid at the place of the locality value `locality`
/// reads from the row's document, `None` where the document has none.
/// Refuses [`crate::errors::PLACEMENT_LOCALITY`] for a locality value that is absent, null or of a type no id takes.
pub(super) fn document_iid(rows: &RowIids, id: EntityIdRef<'_>, locality: impl FnOnce(&str) -> Result<Option<Value>>) -> Result<Iid> {
    match step::placing(rows.class().is_home(), rows.locality_column()) {
        Placing::Home => Ok(id.iid_in(rows.table_iids())),
        Placing::ByColumn(column) => {
            let id = id.into_owned();
            let locality = locality_value(rows.table_iids().table(), column, locality(column)?)?;
            placed_iid(rows, &id, Some(&locality))
        }
        Placing::ById => placed_iid(rows, &id.into_owned(), None),
    }
}

fn placed_iid(rows: &RowIids, id: &EntityId, locality: Option<&EntityId>) -> Result<Iid> {
    rows.of(id, locality).ok_or_else(|| Anomaly::from_code(crate::errors::LOCALITY_UNKEYED, "A placed row's iid was keyed without its locality value"))
}

/// The locality value `value`, read from `table`'s locality column `column`, places a row at, as the writer keys it:
/// refuses [`crate::errors::PLACEMENT_LOCALITY`] for a value that is absent, null or of a type no id takes.
pub(super) fn locality_value(table: &TableRef, column: &str, value: Option<Value>) -> Result<EntityId> {
    let stated = value.filter(|value| step::states_place(matches!(value, Value::Null), matches!(value, Value::Undefined)));
    step::locality_id(stated.map(|value| value.owned_entity_id())).map_err(|refusal| locality_refused(table, column, &refusal))
}

fn locality_refused(table: &TableRef, column: &str, refusal: &LocalityRefusal) -> Anomaly {
    Anomaly::from_code(crate::errors::PLACEMENT_LOCALITY, match refusal {
        LocalityRefusal::Needed => format!("A write to {table} needs its locality column {column}"),
        LocalityRefusal::Untyped => format!("The locality column {column} of {table} holds a value no id takes"),
    })
}
