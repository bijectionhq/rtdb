use rtdb_storage_encoding::ordered::{OrderedSet, StructFields};

#[cfg(test)]
use rtdb_storage_encoding::id::IidReader;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, NullArray, RecordBatch, StructArray, UnionArray};
use arrow_schema::{DataType, Field, SchemaRef, UnionMode};
use rtdb_columnar::{
    EntityIdRef, FundedBatch, copy_event_cells,
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_format::batch::{EventBatch, owned_event_batch};
use rtdb_format::trie::TrieConfig;
use {
    rtdb_storage_encoding::{id::{Iid, PLACEMENT_IMMUTABLE, PLACEMENT_LOCALITY, Place, PlacementClass, RowIids, TableIids}, time::{EventHeader, EventOp, EventPosition, RowVersion}, position::TransactionKey},
    rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::LogicalType, value::Value},
};

use rtdb_storage_encoding::byte_sum::ByteSum;
use crate::live::{IndexBatch, LiveTable, SqlIndexEdit, SqlTable, StagedWrite, TableWrite, document_type_bytes};
#[cfg(test)]
use crate::live::{LiveIndex, identical_types};
use rtdb_schema_vocab::relation_types::{declare_column_types, merge_column_types};

mod pending;
mod placement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placing_step;
#[cfg(test)]
mod tests;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod transaction_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_order;

pub use self::placement::{row_iid, sql_cell, sql_place, sql_place_key, sql_placed};
pub use self::pending::PutDocument;
use self::pending::*;
use self::placing_step::{Placing, placing};
use self::write_order::WritePosition;

pub trait TransactionBase: Clone {
    fn tx_basis(&self) -> Option<TransactionKey>;
    fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys;
    fn contains_table(&self, table: &TableRef) -> bool;
    /// The existing committed live table in this base, if any, used to reuse its schema and put layout.
    fn existing_table(&self, _table: &TableRef) -> Option<&LiveTable> { None }
    /// `table`'s placement class in this base: `Home` unless a committed write declared it placed.
    fn placement(&self, table: &TableRef) -> PlacementClass;
    fn with_transaction_segments(
        &self, key: TransactionKey, segments: &BTreeMap<TableRef, Arc<LiveTable>>,
    ) -> Result<Self>;
    /// This base reading each table of `placements` as placed by its class, which the transaction declared: its reads
    /// key the table's rows as its writes do (SHARD-v1 §7).
    fn with_transaction_placements(&self, placements: &BTreeMap<TableRef, PlacementClass>) -> Result<Self>;
    /// Looks up an active side-index declaration by name in this base's table catalog.
    fn find_index_declaration(&self, name: &str) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration>;
    /// This base reading the side-index declaration changes (`Some` = declared, `None` = dropped) staged by this transaction,
    /// one after another.
    fn with_transaction_index_changes(
        &self,
        changes: &[((TableRef, String), Option<rtdb_schema_vocab::index_declaration::IndexDeclaration>)],
    ) -> Result<Self>;
    /// Optional most-recent live batch for `table` so staging can reuse its exact put schema without re-inferring.
    fn live_batch_hint(&self, _table: &TableRef) -> Option<Arc<IndexBatch>> { None }
}

pub struct TransactionBuffer<S, P = StructFields<Value>> {
    pub(crate) base: S,
    tx_key: TransactionKey,
    budget: Arc<MemoryBudget>,
    reservation: Option<Arc<MemoryReservation>>,
    tables: BTreeMap<TableRef, PendingTable<P>>,
    /// The index edits of the transaction by table and name, in the order of its statements.
    index_changes: Vec<((TableRef, String), SqlIndexEdit)>,
    pub(crate) sql_tables: Vec<SqlTable>,
    next_event_ordinal: u64,
    /// Each table's transaction segment as last read, with the events and declarations it holds; a read appends only what was written since.
    segments: std::sync::Mutex<BTreeMap<TableRef, (Arc<LiveTable>, WritePosition, StructFields<LogicalType>)>>,
}

impl<S: TransactionBase> TransactionBuffer<S> {
    pub fn new(base: S, tx_key: TransactionKey, budget: Arc<MemoryBudget>) -> Result<Self> {
        Self::new_with_doc(base, tx_key, budget)
    }
}

impl<'a, S: TransactionBase> TransactionBuffer<S, std::borrow::Cow<'a, StructFields<Value>>> {
    /// Creates a transaction buffer that can stage borrowed put documents without cloning their cells.
    pub fn new_borrowed(base: S, tx_key: TransactionKey, budget: Arc<MemoryBudget>) -> Result<Self> {
        Self::new_with_doc(base, tx_key, budget)
    }

    /// As [`Self::put_ref`], borrowing `document` without cloning unless calendar date admission mutates it.
    pub fn put_borrowed(&mut self, table: &TableRef, document: &'a StructFields<Value>, valid_time: Interval) -> Result<()> {
        let id = document.get("_id").ok_or_else(|| invalid("Put document has no _id"))?.entity_id()?;
        let iid = self.row_iid(table, &id, Some(document))?;
        self.put_borrowed_at_iid(table, iid, document, valid_time)
    }

    /// As [`Self::put_byte_key_ref`], borrowing `document` without cloning unless calendar date admission mutates it.
    pub fn put_byte_key_borrowed(&mut self, table: &TableRef, document: &'a StructFields<Value>, valid_time: Interval) -> Result<()> {
        let Some(Value::Binary(key)) = document.get("_id") else {
            return Err(invalid("An ordered byte-table put requires a binary _id"));
        };
        let iid = if self.placement(table).is_home() {
            self.base.lineage_keys().binary_iid(table, key)
        } else {
            let id = EntityId::Binary(key.clone());
            self.row_iid(table, &id, Some(document))?
        };
        self.put_borrowed_at_iid(table, iid, document, valid_time)
    }

    /// Stages a borrowed put whose caller has already resolved its placement and IID.
    pub fn put_borrowed_at_iid(
        &mut self, table: &TableRef, iid: Iid, document: &'a StructFields<Value>, valid_time: Interval,
    ) -> Result<()> {
        self.append_pending_to(table, PendingEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid,
            system_from: self.tx_key.system_time, valid_time,
            operation: rtdb_format::event::Operation::Put(std::borrow::Cow::Borrowed(document)), recency: None,
        })
    }
}

impl<S: TransactionBase, P: PutDocument> TransactionBuffer<S, P> {
    fn new_with_doc(base: S, tx_key: TransactionKey, budget: Arc<MemoryBudget>) -> Result<Self> {
        StagedWrite::new(tx_key, base.tx_basis(), BTreeMap::new())?;
        Ok(Self {
            base,
            tx_key,
            budget,
            reservation: None,
            tables: BTreeMap::new(),
            index_changes: Vec::new(),
            sql_tables: Vec::new(),
            next_event_ordinal: 0,
            segments: Default::default(),
        })
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        if let Some(res) = self.reservation.as_mut().and_then(Arc::get_mut) {
            res.extend(bytes)
        } else {
            self.reservation = Some(self.budget.reserve(bytes)?);
            Ok(())
        }
    }
    pub fn tx_key(&self) -> TransactionKey { self.tx_key }

    /// The header assigned to the last event buffered for this table.
    pub fn last_buffered_event(&self, table: &TableRef) -> Option<EventHeader> {
        let pending = self.tables.get(table)?;
        if let Some(batch) = pending.last_batch() {
            batch.headers().last().copied()
        } else {
            pending.events.last().map(PendingEvent::header)
        }
    }


    /// Attaches the erasure units the delete just staged depends on.
    pub fn record_last_delete_units(&mut self, table: &TableRef, units: rtdb_format::event::DeleteUnits) -> Result<()> {
        let Some(encoded) = units.encoded() else { return Ok(()); };
        let valid = self.tables.get(table).is_some_and(|pending| {
            let has_batch = pending.last_batch().is_some();
            let last_plain_delete = pending.events.last().is_some_and(|event| matches!(&event.operation, rtdb_format::event::Operation::Delete(u) if u.is_empty()));
            transaction_step::delete_event_accepts_units(has_batch, last_plain_delete)
        });
        if !valid {
            return Err(invalid("Delete units require their buffered delete"));
        }
        self.charge(encoded.len())?;
        let pending = self.tables.get_mut(table).ok_or_else(|| invalid("Delete units require their buffered delete"))?;
        let event = pending.events.last_mut().ok_or_else(|| invalid("Delete units require their buffered delete"))?;
        event.operation = rtdb_format::event::Operation::Delete(units);
        Ok(())
    }

    /// The key of the database this transaction writes.
    pub fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys { self.base.lineage_keys() }

    /// The iids of `table` in the database this transaction writes.
    pub fn iids(&self, table: &TableRef) -> TableIids { self.base.lineage_keys().table(table) }

    /// The iid this transaction stores `id` under in `table`.
    pub fn entity_iid(&self, table: &TableRef, id: EntityIdRef<'_>) -> Iid { id.iid_in(&self.iids(table)) }

    /// `table`'s placement class: the one this transaction declares, else its base's.
    pub fn placement(&self, table: &TableRef) -> PlacementClass {
        match self.tables.get(table) {
            Some(pending) if !pending.placement().is_home() => pending.placement().clone(),
            _ => self.base.placement(table),
        }
    }

    /// Declares `table` placed by `class`, which staging carries to the table catalog. Refuses [`PLACEMENT_IMMUTABLE`]
    /// where the table holds another placement class; the caller refuses placing a table that holds rows at `Home`.
    pub fn declare_placement(&mut self, table: TableRef, class: PlacementClass) -> Result<()> {
        class.validate_catalog()?;
        let held = self.placement(&table);
        match placing(held == class, held.is_home(), class.is_home()) {
            Placing::Keep => Ok(()),
            Placing::Place => {
                self.tables.entry(table).or_default().extras_mut().placement = class;
                Ok(())
            }
            Placing::Immutable => Err(Anomaly::from_code(
                rtdb_catalog::errors::PLACEMENT_IMMUTABLE, format!("Table {table} keeps the placement class it was declared with"),
            )),
        }
    }

    /// Declares a side index on `declaration.table`, which staging carries to the table catalog.
    pub fn declare_index(&mut self, declaration: rtdb_schema_vocab::index_declaration::IndexDeclaration) -> Result<()> {
        rtdb_schema_vocab::index_declaration::IndexDeclaration::validate_name(&declaration.name)?;
        self.change_index((declaration.table.clone(), declaration.name.clone()), SqlIndexEdit::Install(declaration))
    }

    /// Drops the side-index declaration `(table, name)`, which staging removes from the table catalog.
    pub fn drop_index(&mut self, table: TableRef, name: String) -> Result<()> {
        self.change_index((table, name), SqlIndexEdit::Drop)
    }

    /// Holds `change` after the edits before it: the writer runs them one after another, as the statements were.
    fn change_index(&mut self, key: (TableRef, String), change: SqlIndexEdit) -> Result<()> {
        self.index_changes.push((key, change));
        Ok(())
    }

    /// Looks up the effective side-index declaration named `name`, layering this transaction's own
    /// index declarations and drops over the base snapshot's table catalog.
    pub fn index_declaration_by_name(&self, name: &str) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        match self.index_changes.iter().rev().find(|((_, held), _)| held == name) {
            None => self.base.find_index_declaration(name),
            Some((_, SqlIndexEdit::Drop)) => None,
            Some((_, SqlIndexEdit::Install(declaration))) => Some(declaration.clone()),
        }
    }

    /// The iid this transaction keys `id` under in `table`, whose put carries `document`: see [`row_iid`].
    pub fn row_iid(&self, table: &TableRef, id: &EntityId, document: Option<&StructFields<Value>>) -> Result<Iid> {
        row_iid(self.base.lineage_keys(), table, &self.placement(table), id, document)
    }

    pub fn declare_table(&mut self, table: TableRef, columns: impl IntoIterator<Item = String>) -> Result<()> {
        let columns: Vec<_> = columns.into_iter().collect();
        let table_bytes = ByteSum::of(table.schema.capacity()).plus(table.table.capacity()).plus(4096).get().ok_or_else(|| invalid("Declared table size overflow"))?;
        let bytes = columns.iter().try_fold(table_bytes, |bytes, name| ByteSum::of(bytes).plus(name.capacity()).plus(4096).get().ok_or_else(|| invalid("Declared schema size overflow")))?;
        self.charge(bytes)?;
        let extras = self.tables.entry(table).or_default().extras_mut();
        for name in columns { extras.declared.to_mut().entry(name).or_insert(LogicalType::Nothing); }
        Ok(())
    }

    /// Borrow an immutable schema until another declaration changes it.
    /// Reserve the same bytes as owned fields before publishing the borrowed view.
    pub fn declare_static_document_types(&mut self, table: &TableRef, fields: &'static StructFields<LogicalType>) -> Result<()> {
        let pending = self.tables.get(table).ok_or_else(|| invalid("Put schema requires an open table write"))?;
        if fields.is_empty() || std::ptr::eq(pending.declared(), fields) { return Ok(()); }
        if !pending.declared().is_empty() {
            return self.declare_document_types(table, fields);
        }
        let bytes = fields.iter().try_fold(0, |total, (name, ty)| {
            ByteSum::of(total).plus(document_type_bytes(name, ty, None)?).get()
                .ok_or_else(|| invalid("Declared schema size overflow"))
        })?;
        self.charge(bytes)?;
        self.tables.get_mut(table).ok_or_else(|| invalid("Put schema requires an open table write"))?
            .extras_mut().declared = std::borrow::Cow::Borrowed(fields);
        Ok(())
    }

    pub fn declare_document_types<'a>(&mut self, table: &TableRef, fields: impl IntoIterator<Item = (&'a String, &'a LogicalType)>) -> Result<()> {
        if !self.tables.contains_key(table) {
            return Err(invalid("Put schema requires an open table write"));
        }
        for (name, ty) in fields {
            let (unchanged, bytes, merged) = {
                let pending = self.tables.get(table).ok_or_else(|| invalid("Put schema requires an open table write"))?;
                let existing = pending.declared().get(name);
                if transaction_step::column_type_unchanged(existing.is_some(), existing == Some(ty)) {
                    (true, 0, None)
                } else {
                    let bytes = document_type_bytes(name, ty, existing)?;
                    let merged = existing.map_or_else(|| ty.clone(), |existing| existing.join(ty));
                    (false, bytes, Some(merged))
                }
            };
            if unchanged { continue; }
            self.charge(bytes)?;
            if let Some(merged) = merged {
                self.tables.get_mut(table).ok_or_else(|| invalid("Put schema requires an open table write"))?
                    .extras_mut().declared.to_mut().insert(name.clone(), merged);
            }
        }
        Ok(())
    }
    /// Holds a `CREATE TABLE` after the statements before it. The table is one that the transaction opened.
    pub fn create_sql_table(&mut self, table: &TableRef, columns: &[(String, LogicalType)], primary_key: Vec<String>, placement: PlacementClass) -> Result<()> {
        // The columns join the types that they are given, and the rows would be read under a type that no statement declares.
        if let Some(held) = self.tables.get(table) && let Some((name, _)) = columns.iter()
            .find(|(name, ty)| {
                let declared = held.sql_declarations().get(name);
                transaction_step::sql_column_conflicts(declared.is_some(), declared == Some(ty))
            })
        {
            return Err(Anomaly::from_code(crate::errors::SCHEMA_TYPE_CHANGE,
                format!("CREATE TABLE {table} follows one in the same transaction that gives column {name} another type")));
        }
        if transaction_step::placement_requires_declaration(placement.is_home()) {
            self.declare_placement(table.clone(), placement.clone())?;
        }
        self.record_sql_declaration(table, columns)?;
        self.sql_tables.push(SqlTable {
            primary_key,
            table: table.clone(), columns: columns.iter().cloned().collect(), placement, after: self.index_changes.len(),
        });
        Ok(())
    }

    pub fn record_sql_declaration(
        &mut self, table: &TableRef, fields: &[(String, LogicalType)],
    ) -> Result<()> {
        self.declare_document_types(table, fields.iter().map(|(name, ty)| (name, ty)))?;
        for (name, ty) in fields {
            let (bytes, merged) = {
                let pending = self.tables.get(table).ok_or_else(|| invalid("SQL declaration requires an open table write"))?;
                let old = pending.sql_declarations().get(name);
                let bytes = document_type_bytes(name, ty, old)?;
                let merged = old.map_or_else(|| ty.clone(), |old| old.join(ty));
                (bytes, merged)
            };
            self.charge(bytes)?;
            self.tables.get_mut(table).ok_or_else(|| invalid("SQL declaration requires an open table write"))?
                .extras_mut().sql_declarations.get_or_insert_with(StructFields::default).insert(name.clone(), merged);
        }
        Ok(())
    }

    pub fn put(&mut self, table: TableRef, document: StructFields<Value>, valid_time: Interval) -> Result<()> {
        self.put_ref(&table, document, valid_time)
    }

    /// As [`Self::put`], borrowing `table` and cloning it only on the table's first write.
    pub fn put_ref(&mut self, table: &TableRef, document: StructFields<Value>, valid_time: Interval) -> Result<()> {
        let id = document.get("_id").ok_or_else(|| invalid("Put document has no _id"))?.entity_id()?;
        self.put_with_id_ref(table, document, valid_time, id)
    }

    /// Stages a resolved ordered byte-table put under its original binary key.
    pub fn put_byte_key(&mut self, table: TableRef, document: StructFields<Value>, valid_time: Interval) -> Result<()> {
        self.put_byte_key_ref(&table, document, valid_time)
    }

    /// As [`Self::put_byte_key`], borrowing `table` and cloning it only on the table's first write.
    pub fn put_byte_key_ref(&mut self, table: &TableRef, document: StructFields<Value>, valid_time: Interval) -> Result<()> {
        let Some(Value::Binary(key)) = document.get("_id") else {
            return Err(invalid("An ordered byte-table put requires a binary _id"));
        };
        let iid = if self.placement(table).is_home() {
            self.base.lineage_keys().binary_iid(table, key)
        } else {
            let id = EntityId::Binary(key.clone());
            self.row_iid(table, &id, Some(&document))?
        };
        self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::Put(document), recency: None })
    }

    fn put_with_id_ref(&mut self, table: &TableRef, document: StructFields<Value>, valid_time: Interval, id: EntityId) -> Result<()> {
        let iid = self.row_iid(table, &id, Some(&document))?;
        self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::Put(document), recency: None })
    }
    pub fn delete(&mut self, table: TableRef, id: &EntityId, valid_time: Interval) -> Result<()> {
        let iid = self.row_iid(&table, id, None)?;
        self.append(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::DELETE, recency: None })
    }
    /// The address that a record states for the row `id` of `table`, which is placed by a column other than `_id`
    /// (SHARD-v1 §7). Refuses an address of any other row, and one at another place where `locality` is known.
    fn stated_iid(&self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>, stated: Iid) -> Result<Iid> {
        if !RowIids::new(self.iids(table), self.placement(table)).states(id, locality, stated) {
            return Err(invalid(format!("A stated address in {table} is not the address of its row")));
        }
        Ok(stated)
    }
    /// Deletes the row `id` over `valid_time` at the address `stated` for it: how a row that is keyed by its locality
    /// value as well as its `_id` is deleted at its place.
    pub fn delete_placed(
        &mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>, stated: Iid, valid_time: Interval,
    ) -> Result<()> {
        let iid = self.stated_iid(table, id, locality, stated)?;
        self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::DELETE, recency: None }).map(drop)
    }
    pub fn erase(&mut self, table: TableRef, id: &EntityId) -> Result<()> {
        let iid = self.row_iid(&table, id, None)?;
        self.erase_iid(&table, iid)
    }
    /// Erases the row `id` at the address `stated` for it: see [`Self::delete_placed`].
    pub fn erase_placed(&mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>, stated: Iid) -> Result<()> {
        let iid = self.stated_iid(table, id, locality, stated)?;
        self.erase_iid(table, iid)
    }
    fn erase_iid(&mut self, table: &TableRef, iid: Iid) -> Result<()> {
        self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time: Interval::ALL, operation: StoredOperation::Erase, recency: None }).map(drop)
    }

    /// The events staged so far. Each takes the next ordinal.
    pub fn staged_events(&self) -> u64 { self.next_event_ordinal }

    pub fn append(&mut self, table: TableRef, event: StoredEvent) -> Result<()> { self.append_to(&table, event) }
    /// As `append`, copying the table reference only for the table's first write.
    pub fn append_to(&mut self, table: &TableRef, event: StoredEvent) -> Result<()> {
        self.append_pending_to(table, PendingEvent::from(event))
    }

    fn append_pending_to(&mut self, table: &TableRef, mut event: PendingEvent<P>) -> Result<()> {
        self.validate_staged_event(&mut event)?;
        let bytes = event_charge_bytes(table, &event)?;
        let ordinal = self.next_event_ordinal;
        let next = crate::live::event_revision::claim(ordinal, 1).ok_or_else(|| invalid("Event ordinal exhausted"))?;
        event.position = Some(EventPosition { transaction: self.tx_key.tx_id, ordinal });
        self.charge(bytes)?;
        if let Some(pending) = self.tables.get_mut(table) {
            pending.events.push(event);
        } else {
            self.tables.insert(table.clone(), PendingTable::with_first_event(event));
        }
        self.next_event_ordinal = next;
        Ok(())
    }

    fn validate_staged_event(&self, event: &mut PendingEvent<P>) -> Result<()> {
        if event.entity_key.is_some() {
            return Err(invalid("The transaction event has a retired entity-key layout"));
        }
        if !crate::live::event_revision::matches_transaction(event.system_from.0, self.tx_key.system_time.0) {
            return Err(invalid("Transaction event has another system time"));
        }
        if !transaction_step::event_positions_unassigned(event.commit_position.into(), event.position.is_some()) {
            return Err(invalid("The transaction buffer assigns commit and event positions"));
        }
        if let rtdb_format::event::Operation::Put(document) = &mut event.operation {
            document.admit_object_dates()?;
        }
        Ok(())
    }

    pub fn append_batch(&mut self, table: &TableRef, batch: FundedBatch) -> Result<()> {
        self.append_unpositioned_batch(table, batch, None)
    }

    /// Stages puts assembled from differing schemas, retaining their original declarations.
    pub fn append_assembled_put_batch(
        &mut self, table: &TableRef, batch: FundedBatch, declarations: &StructFields<LogicalType>,
    ) -> Result<()> {
        self.append_unpositioned_batch(table, batch, Some(declarations))
    }

    /// Stages Arrow put documents under the headers they were resolved with, building the staged rows from both at once.
    pub fn append_put_documents(
        &mut self, table: &TableRef, documents: arrow_array::ArrayRef, headers: Vec<EventHeader>, source_bytes: Option<usize>,
    ) -> Result<()> {
        self.append_written_puts(table, headers, None, |headers, budget| rtdb_format::batch::owned_put_batch(documents, headers, source_bytes, budget))
    }

    /// Stages a row-derived put whose Arrow buffers already carry memory grants.
    /// Their observed cells contribute to the table schema as rows, with no additional declaration.
    /// The row lies at the address of `id`, as [`Self::put`] keys it. `cells` hold its locality value.
    pub fn append_funded_put_document(
        &mut self, table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>, document: rtdb_columnar::FundedColumn,
        valid_time: Interval,
    ) -> Result<()> {
        let header = EventHeader {
            iid: self.row_iid(table, id, cells)?, system_from: self.tx_key.system_time, valid_time, op: EventOp::Put,
            position: None, commit_position: 0,
        };
        self.append_written_puts(table, vec![header], Some(&StructFields::new()), |headers, budget| {
            rtdb_format::batch::funded_put_column_batch(document, headers, budget)
        })
    }

    fn append_unpositioned_batch(
        &mut self, table: &TableRef, batch: FundedBatch, assembled_declarations: Option<&StructFields<LogicalType>>,
    ) -> Result<()> {
        let rows = batch.num_rows();
        if !transaction_step::batch_has_rows(rows) { return Ok(()); }
        if batch.schema().index_of(rtdb_format::event::EVENT_POSITION_FIELD).is_ok() {
            return Err(invalid("The transaction buffer assigns Arrow event positions"));
        }
        let ordinals = self.next_ordinals(rows)?;
        let end = ordinals.end;
        let transaction = self.tx_key.tx_id;
        let positions = ordinals.map(|ordinal| EventPosition { transaction, ordinal });
        let positioned = rtdb_format::batch::append_event_positions(&batch, positions, &self.budget)?;
        self.push_batch(table, IndexBatch::from_funded(positioned, &self.budget)?, assembled_declarations, end)
    }

    /// Writes puts with `write` from `headers` once their event positions are assigned, so the staged rows are encoded
    /// from the very headers the batch keeps.
    fn append_written_puts(
        &mut self, table: &TableRef, mut headers: Vec<EventHeader>,
        declarations: Option<&StructFields<LogicalType>>,
        write: impl FnOnce(&[EventHeader], &Arc<MemoryBudget>) -> Result<FundedBatch>,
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
        self.push_batch(table, IndexBatch::from_written_headers(batch, headers, &self.budget)?, declarations, end)
    }

    fn next_ordinals(&self, rows: usize) -> Result<std::ops::Range<u64>> {
        let start = self.next_event_ordinal;
        let rows = u64::try_from(rows).map_err(|_| invalid("Event ordinal exhausted"))?;
        let end = crate::live::event_revision::claim(start, rows).ok_or_else(|| invalid("Event ordinal exhausted"))?;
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
        let header_bytes = transaction_step::batch_header_reservation_bytes(table.schema.len(), table.table.len())
            .ok_or_else(|| invalid("Transaction batch header size overflow"))?;
        let source = match assembled_declarations {
            Some(decls) => decls,
            None => batch.put_types(),
        };
        let (declarations, decl_bytes) = self.collect_batch_declarations(table, source)?;
        let total_bytes = ByteSum::of(header_bytes).plus(decl_bytes).get()
            .ok_or_else(|| invalid("Transaction batch header size overflow"))?;
        let pending_batch = PendingBatch {
            preceding_events: self.tables.get(table).map_or(0, |pending| pending.events.len()),
            batch,
            can_concat: transaction_step::batch_can_concat(assembled_declarations.is_some()),
        };
        self.charge(total_bytes)?;
        let extras = self.tables.entry(table.clone()).or_default().extras_mut();
        for (name, ty) in declarations {
            extras.declared.to_mut().insert(name, ty);
        }
        extras.batches.push(pending_batch);
        self.next_event_ordinal = end;
        Ok(())
    }

    fn collect_batch_declarations(
        &self,
        table: &TableRef,
        source: &StructFields<LogicalType>,
    ) -> Result<(Vec<(String, LogicalType)>, usize)> {
        let pending = self.tables.get(table);
        let mut declarations = Vec::new();
        let mut total_bytes = 0usize;
        for (name, ty) in source {
            let existing = pending.and_then(|pending| pending.declared().get(name));
            if transaction_step::column_type_unchanged(existing.is_some(), existing == Some(ty)) { continue; }
            let bytes = document_type_bytes(name, ty, existing)?;
            total_bytes = ByteSum::of(total_bytes).plus(bytes).get()
                .ok_or_else(|| invalid("Declared schema size overflow"))?;
            let merged = existing.map_or_else(|| ty.clone(), |existing| existing.join(ty));
            declarations.push((name.clone(), merged));
        }
        Ok((declarations, total_bytes))
    }

    pub fn has_pending_table(&self, table: &TableRef) -> bool { self.tables.contains_key(table) }
    /// Whether [`Self::snapshot`] contains `table`, answered without building the snapshot's transaction segments.
    pub fn contains_table(&self, table: &TableRef) -> bool {
        transaction_step::table_visible_in_buffer(self.has_pending_table(table), self.base.contains_table(table))
    }

    pub fn snapshot(&self) -> Result<S> {
        self.snapshot_over(&self.base)
    }
    /// `base` with this transaction's writes so far layered over it, as [`Self::snapshot`] layers them over the
    /// transaction's own base: across shards (SHARD-v1 §4) another shard's part of the read the transaction resolves
    /// against, at the same version.
    pub fn snapshot_over(&self, base: &S) -> Result<S> {
        let mut segments = self.segments.lock().map_err(|_| invalid("Transaction segment cache was poisoned"))?;
        for (table, pending) in &self.tables {
            self.refresh_segment(&mut segments, table, pending)?;
        }
        let current = segments.iter().map(|(table, (segment, ..))| (table.clone(), Arc::clone(segment))).collect();
        let view = base.with_transaction_segments(self.tx_key, &current)?;
        self.apply_transaction_overlays(view)
    }

    fn apply_transaction_overlays(&self, mut view: S) -> Result<S> {
        let placements: BTreeMap<_, _> = self.tables.iter()
            .filter(|(_, pending)| transaction_step::placement_requires_declaration(pending.placement().is_home()))
            .map(|(table, pending)| (table.clone(), pending.placement().clone())).collect();
        if !placements.is_empty() {
            view = view.with_transaction_placements(&placements)?;
        }
        if !self.index_changes.is_empty() {
            let active = self.active_index_changes();
            view = view.with_transaction_index_changes(&active)?;
        }
        Ok(view)
    }

    fn active_index_changes(&self) -> Vec<((TableRef, String), Option<rtdb_schema_vocab::index_declaration::IndexDeclaration>)> {
        self.index_changes.iter().filter_map(|(key, change)| {
            let declaration = match change {
                SqlIndexEdit::Install(declaration) => Some(declaration.clone()),
                SqlIndexEdit::Drop => None,
            };
            Some((key.clone(), declaration))
        }).collect()
    }
    /// The transaction's own segment of one table as written so far, the reference's `OpenTx.Table`: empty for a table it has not written.
    #[cfg(test)]
    pub fn transaction_segment(&self, table: &TableRef) -> Result<Arc<LiveTable>> {
        let Some(pending) = self.tables.get(table) else {
            return Ok(Arc::new(LiveTable::new(table.clone(), TrieConfig::default())));
        };
        let mut segments = self.segments.lock().map_err(|_| invalid("Transaction segment cache was poisoned"))?;
        self.refresh_segment(&mut segments, table, pending)
    }
    /// Appends what was written to `table` since its segment was last read.
    fn refresh_segment(
        &self, segments: &mut BTreeMap<TableRef, (Arc<LiveTable>, WritePosition, StructFields<LogicalType>)>, table: &TableRef, pending: &PendingTable<P>,
    ) -> Result<Arc<LiveTable>> {
        let (segment, done, declared) = match segments.get(table) {
            Some((segment, done, declared)) => (Arc::clone(segment), *done, Some(declared)),
            None => (Arc::new(LiveTable::new(table.clone(), TrieConfig::default())), WritePosition::default(), None),
        };
        let position = pending.position();
        if transaction_step::segment_is_current(done == position, declared == Some(pending.declared())) {
            return Ok(segment);
        }
        let segment = Arc::new(pending.append_since(done, &segment, self.tx_key.system_time, &self.budget)?);
        segments.insert(table.clone(), (Arc::clone(&segment), position, pending.declared().clone()));
        Ok(segment)
    }
    pub fn stage(mut self) -> Result<StagedWrite> {
        // The segments only served the transaction's own reads; the staged write supersedes them.
        if let Ok(segments) = self.segments.get_mut() { segments.clear(); }
        let shared_time_col: std::sync::OnceLock<rtdb_columnar::FundedColumn> = std::sync::OnceLock::new();
        let mut tables = BTreeMap::new();
        let mut multi_horizons = Vec::new();
        for (table, pending) in self.tables {
            let template = self.base.existing_table(&table).and_then(LiveTable::latest_batch).map(Arc::as_ref);
            let is_receipts = rtdb_fold_core::temporal::time_map::is_receipts_table(&table);
            let mut single_horizon = [None; 1];
            let horizons_slice: Option<&[Option<Timestamp>]> = if is_receipts && pending.batches().is_empty() {
                let events = pending.events.as_slice();
                if events.len() == 1 {
                    single_horizon[0] = crate::live::rows::receipt_horizon(&events[0])?;
                    Some(&single_horizon[..])
                } else {
                    multi_horizons.clear();
                    multi_horizons.reserve(events.len());
                    for event in events {
                        multi_horizons.push(crate::live::rows::receipt_horizon(event)?);
                    }
                    Some(multi_horizons.as_slice())
                }
            } else {
                None
            };
            let shared_time = if template.is_none() && pending.events.len() == 1 && pending.batches().is_empty() {
                let col = shared_time_col.get_or_init(|| rtdb_format::batch::shared_timestamp_column(self.tx_key.system_time));
                Some((self.tx_key.system_time, col))
            } else {
                None
            };
            let batch = pending.copy_since_with_base(WritePosition::default(), template, horizons_slice, shared_time, &self.budget)?;
            let batch = if is_receipts && horizons_slice.is_none() {
                batch.with_receipt_retry_horizons(&self.budget)?
            } else {
                batch
            };
            let write = match pending.extras {
                Some(extras) => {
                    let mut w = TableWrite::from_batch_with_types(batch, &extras.declared).with_placement(extras.placement);
                    if let Some(sql_declarations) = extras.sql_declarations {
                        w = w.with_declarations_if_nonempty(sql_declarations);
                    }
                    w
                }
                None => TableWrite::from_batch(batch),
            };
            tables.insert(table, write);
        }
        Ok(StagedWrite::new(self.tx_key, self.base.tx_basis(), tables)?
            .with_index_changes(self.index_changes)
            .with_sql_tables(self.sql_tables))
    }
    pub(crate) fn materialize(&self) -> Result<StagedWrite> {
        let shared_time_col = self.tables.values().any(|p| p.events.len() == 1 && p.batches().is_empty())
            .then(|| rtdb_format::batch::shared_timestamp_column(self.tx_key.system_time));
        let shared_time = shared_time_col.as_ref().map(|col| (self.tx_key.system_time, col));
        let tables = self.tables.iter().map(|(table, pending)| {
            let template = self.base.existing_table(table).and_then(LiveTable::latest_batch).map(Arc::as_ref);
            let is_receipts = rtdb_fold_core::temporal::time_map::is_receipts_table(table);
            let horizons = if is_receipts && pending.batches().is_empty() {
                let events = pending.events.as_slice();
                let mut h = Vec::with_capacity(events.len());
                for event in events {
                    h.push(crate::live::rows::receipt_horizon(event)?);
                }
                Some(h)
            } else {
                None
            };
            let batch = pending.copy_since_with_base(WritePosition::default(), template, horizons.as_deref(), shared_time, &self.budget)?;
            let batch = if is_receipts && horizons.is_none() {
                batch.with_receipt_retry_horizons(&self.budget)?
            } else {
                batch
            };
            Ok((table.clone(), TableWrite::from_batch_with_types(batch, pending.declared())
                .with_declarations_if_nonempty(pending.sql_declarations().clone()).with_placement(pending.placement().clone())))
        }).collect::<Result<_>>()?;
        Ok(StagedWrite::new(self.tx_key, self.base.tx_basis(), tables)?
            .with_index_changes(self.index_changes.clone())
            .with_sql_tables(self.sql_tables.clone()))
    }
}

fn event_charge_bytes<P: PutDocument>(table: &TableRef, event: &PendingEvent<P>) -> Result<usize> {
    let document_bytes = match &event.operation {
        rtdb_format::event::Operation::Put(document) => Value::document_retained_bytes(document.as_fields())?,
        rtdb_format::event::Operation::Delete(units) => units.encoded().map_or(0, <[u8]>::len),
        rtdb_format::event::Operation::Erase | rtdb_format::event::Operation::Redacted => 0,
    };
    transaction_step::event_admission_bytes(document_bytes, 0, table.schema.len(), table.table.len())
        .ok_or_else(|| invalid("Transaction event size overflow"))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_LIVE_INDEX, message.to_string()) }
