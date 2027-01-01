use super::*;
use super::rebind_step::{Beside, NOTHING, changes_catalog, loses_nothing, stands_at};
use crate::live::boundary::{self, BatchOrder};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staged_step;
use staged_step::{self as step, Act};

/// Why a staged write stays where it is.
enum Unmoved {
    /// It holds something that a move does not take along, so it is decided afresh.
    Declined,
    Failed(Anomaly),
}
impl From<Anomaly> for Unmoved {
    fn from(failure: Anomaly) -> Self { Self::Failed(failure) }
}

type Moved<T> = std::result::Result<T, Unmoved>;

fn keep(holds: bool) -> Moved<()> {
    if holds { Ok(()) } else { Err(Unmoved::Declined) }
}

/// The answer of a move to its caller: `None` for a write that has to be decided afresh.
fn settle<T>(moved: Moved<T>) -> Result<Option<T>> {
    match moved {
        Ok(moved) => Ok(Some(moved)),
        Err(Unmoved::Declined) => Ok(None),
        Err(Unmoved::Failed(failure)) => Err(failure),
    }
}

fn act_of(op: EventOp) -> Act {
    match op {
        EventOp::Put => Act::Put,
        EventOp::Delete => Act::Delete,
        EventOp::Erase | EventOp::Redacted => Act::Other,
    }
}

/// The ordinal of an event that states a position in the transaction `own`.
fn ordinal_in(header: &EventHeader, own: TxId) -> Option<u64> {
    header.position.and_then(|position| step::kept_ordinal(position.transaction == own, position.ordinal))
}

#[derive(Clone, Debug)]
pub struct TableWrite {
    pub(super) column_types: Arc<StructFields<LogicalType>>,
    pub(super) declared_columns: Arc<StructFields<LogicalType>>,
    pub(super) batch: Option<Arc<IndexBatch>>,
    /// The placement class this write declares for its table (SHARD-v1 §7); `Home` declares none.
    pub(super) placement: rtdb_storage_encoding::id::PlacementClass,
}
fn empty_declared_columns() -> Arc<StructFields<LogicalType>> {
    static EMPTY: OnceLock<Arc<StructFields<LogicalType>>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::new(StructFields::default())))
}

impl TableWrite {
    pub fn new(column_types: StructFields<LogicalType>, batch: Option<Arc<IndexBatch>>) -> Self {
        match batch {
            Some(batch) => Self::from_batch_with_types(batch, &column_types),
            None => Self {
                column_types: Arc::new(column_types), declared_columns: empty_declared_columns(), batch: None,
                placement: rtdb_storage_encoding::id::PlacementClass::Home,
            },
        }
    }

    /// A declaration only widens fields it names. Fields omitted from it
    /// (such as the receipt ID) remain unchanged, even if required.
    fn apply_types(&mut self, declared: &StructFields<LogicalType>) {
        if declared.iter().all(|(name, ty)| self.column_types.get(name).is_some_and(|held| type_absorbs(held, ty))) {
            return;
        }
        self.column_types = Arc::new(declare_column_types(&self.column_types, declared));
    }

    pub(crate) fn from_batch_with_types(batch: Arc<IndexBatch>, types: &StructFields<LogicalType>) -> Self {
        let mut write = Self::from_batch(batch);
        write.apply_types(types);
        write
    }

    /// Fast constructor for a plain table write carrying only a staged batch (no extra declarations or placement).
    pub(crate) fn from_batch(batch: Arc<IndexBatch>) -> Self {
        let column_types = Arc::clone(batch.put_types_arc());
        Self {
            column_types,
            declared_columns: empty_declared_columns(),
            batch: Some(batch),
            placement: rtdb_storage_encoding::id::PlacementClass::Home,
        }
    }
    /// This write declaring its table placed by `placement`, which registering it folds into the table catalog.
    pub fn with_placement(mut self, placement: rtdb_storage_encoding::id::PlacementClass) -> Self {
        self.placement = placement;
        self
    }
    pub fn placement(&self) -> &rtdb_storage_encoding::id::PlacementClass { &self.placement }
    /// This write with the rows `rows`, sharing its types. None where the type object of the rows is another one than that of
    /// its own rows: the types of the write then have to be derived from theirs.
    pub fn with_rows_of_same_types(&self, rows: &Arc<IndexBatch>) -> Option<Self> {
        let own = self.batch.as_ref()?;
        Arc::ptr_eq(own.put_types_arc(), rows.put_types_arc()).then(|| Self { batch: Some(Arc::clone(rows)), ..self.clone() })
    }
    pub fn with_declarations(mut self, declared_columns: impl Into<Arc<StructFields<LogicalType>>>) -> Self {
        let declared_columns = declared_columns.into();
        if !declared_columns.is_empty() {
            self.apply_types(&declared_columns);
            self.declared_columns = declared_columns;
        } else {
            self.declared_columns = empty_declared_columns();
        }
        self
    }
    pub fn with_declarations_if_nonempty(self, declared_columns: StructFields<LogicalType>) -> Self {
        if declared_columns.is_empty() { self } else { self.with_declarations(declared_columns) }
    }
    pub fn declared_columns(&self) -> &StructFields<LogicalType> { &self.declared_columns }
    pub fn column_types(&self) -> &StructFields<LogicalType> { &self.column_types }
    pub fn batch(&self) -> Option<&Arc<IndexBatch>> { self.batch.as_ref() }
    pub fn row_count(&self) -> usize { self.batch.as_ref().map_or(0, |batch| batch.len()) }

    /// The batch of a table that a move can take along whole.
    fn plain_batch(&self) -> Option<&Arc<IndexBatch>> {
        self.batch().filter(|batch| {
            step::plain_table(self.placement.is_home(), !self.declared_columns.is_empty(), batch.has_origin_column())
        })
    }
}

enum TableRebind<'a> {
    /// Typed data table: Put/Delete rows with invariant `_id`, `iid`, and `valid_time`; Put rows patch `_written_basis`.
    Data,
    /// Auxiliary typed index table (`$places`, `$units`): Put rows with invariant `_id` and `iid`,
    /// `valid_time` rebound to `[tx_key.system_time, MAX)`, and `_written_basis` patched.
    Index,
    /// `$changes` index table: Put rows whose `_id` carries the 8-byte big-endian position at `pos_offsets[row]`,
    /// `iid` recomputed from the new `_id`, `valid_time` rebound to `[tx_key.system_time, MAX)`, and `_written_basis` patched.
    Changes { pos_offsets: &'a [usize] },
}

#[derive(Clone, Debug)]
pub enum SqlIndexEdit {
    Install(rtdb_schema_vocab::index_declaration::IndexDeclaration),
    Drop,
}

/// What one `CREATE TABLE` of a SQL transaction declares. The writer runs it after the `after` index edits before it.
#[derive(Clone, Debug)]
pub struct SqlTable {
    pub primary_key: Vec<String>,
    pub table: TableRef,
    pub columns: StructFields<LogicalType>,
    pub placement: rtdb_storage_encoding::id::PlacementClass,
    pub after: usize,
}

#[derive(Clone, Debug)]
pub struct StagedWrite {
    pub(super) order: BatchOrder,
    pub(super) tables: BTreeMap<TableRef, TableWrite>,
    pub(super) labels: Vec<Vec<u8>>,
    pub(super) renewed: std::collections::BTreeSet<TableRef>,
    /// The SQL index edits of this batch by table and name, in the order that they were made.
    pub(super) index_changes: Vec<((TableRef, String), SqlIndexEdit)>,
    /// The tables that a SQL transaction creates, in the order of its statements.
    pub(super) sql_tables: Vec<SqlTable>,
    /// The signed index entries this write derives, which applying it adds to the head sections.
    pub(super) index: rtdb_index::section::IndexDelta,
    /// Changes to the folded expiry index.
    pub(super) automatic_expiries: BTreeMap<crate::expiry_deadline::ExpiryDeadline, bool>,
    /// The places of instant series that lost a sample to this write's erase, for the interests that select them. The head
    /// marks the table alone.
    pub(super) erased_series: std::collections::BTreeSet<(TableRef, Vec<u8>)>,
    pub(super) segments: OnceLock<BTreeMap<TableRef, Arc<LiveTable>>>,
}
impl StagedWrite {
    pub fn new(tx_key: TransactionKey, predecessor: Option<TransactionKey>, tables: BTreeMap<TableRef, TableWrite>) -> Result<Self> {
        let order = boundary::stage(predecessor, tx_key)
            .ok_or_else(|| invalid("Transaction key does not advance its predecessor"))?;
        for write in tables.values() {
            if let Some(batch) = write.batch() {
                if !batch.has_system_time(tx_key.system_time) {
                    return Err(invalid("Staged event has another transaction's system time"));
                }
                if !step::present_layout(batch.has_entity_keys(), batch.has_commit_positions()) {
                    return Err(invalid("Staged events have a retired event layout"));
                }
            }
        }
        Ok(Self {
            order,
            tables,
            labels: Vec::new(),
            renewed: Default::default(),
            index_changes: Vec::new(),
            sql_tables: Vec::new(),
            index: BTreeMap::new(),
            automatic_expiries: BTreeMap::new(),
            erased_series: Default::default(),
            segments: OnceLock::new(),
        })
    }
    pub fn tx_key(&self) -> TransactionKey { self.order.key() }

    /// What this write carries beside its tables. Every field of the write is named here, so a new one must say how a rebind
    /// treats it.
    fn beside(&self) -> Beside {
        let Self {
            order: _, tables: _, labels, renewed, index_changes, sql_tables, index, automatic_expiries, erased_series,
            segments: _,
        } = self;
        Beside {
            labels: !labels.is_empty(), renewed: !renewed.is_empty(), index_changes: !index_changes.is_empty(),
            sql_tables: !sql_tables.is_empty(), index: !index.is_empty(), automatic_expiries: !automatic_expiries.is_empty(),
            erased_series: !erased_series.is_empty(),
        }
    }

    /// The ordinal of an event that states a position in this write's transaction.
    fn own_ordinal(&self, header: &EventHeader) -> Option<u64> {
        ordinal_in(header, self.tx_key().tx_id)
    }

    /// How many events a table has, if they are all puts or all deletes and stand in their own order.
    fn events_in_order(&self, write: &TableWrite) -> Option<u64> {
        let headers = write.plain_batch()?.headers();
        let first = act_of(headers.first()?.op);
        headers.iter().enumerate().all(|(ordinal, header)| {
            step::goes_on(first, act_of(header.op)) && stands_at(self.own_ordinal(header), ordinal as u64)
        }).then_some(headers.len() as u64)
    }

    /// The ordinal of the one receipt that this write puts.
    fn receipt_ordinal(&self, ledger: &TableWrite) -> Option<u64> {
        let [header] = ledger.plain_batch()?.headers() else { return None };
        self.own_ordinal(header).filter(|_| step::admits_act(act_of(header.op), false))
    }

    /// Only a single-table application batch (all puts or all deletes) and its receipt have a bounded order patch.
    /// The caller checks the request, table definition and transaction sections.
    pub fn can_rebind_order(&self, table: &TableRef) -> bool {
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        if !step::holds_named(self.tables.len(), 1, *table != receipts) || !loses_nothing(self.beside(), NOTHING) {
            return false;
        }
        let (Some(user), Some(ledger)) = (self.tables.get(table), self.tables.get(&receipts)) else { return false };
        self.events_in_order(user).is_some_and(|events| stands_at(self.receipt_ordinal(ledger), events))
    }

    /// Rebind order headers and basis/receipt cells in place, sharing every unchanged Arrow payload buffer.
    #[allow(clippy::too_many_arguments)]
    pub fn rebind_order(
        self, table: &TableRef, tx_key: TransactionKey, predecessor: Option<TransactionKey>,
        valid_times: Option<&[Interval]>, receipt_encoded: &[u8], basis_bytes: Option<&[u8]>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if !self.can_rebind_order(table) { return Ok(None); }
        settle(self.move_order(table, tx_key, predecessor, valid_times, receipt_encoded, basis_bytes, memory))
    }

    #[allow(clippy::too_many_arguments)]
    fn move_order(
        mut self, table: &TableRef, tx_key: TransactionKey, predecessor: Option<TransactionKey>,
        valid_times: Option<&[Interval]>, receipt_encoded: &[u8], basis_bytes: Option<&[u8]>, memory: &Arc<MemoryBudget>,
    ) -> Moved<Self> {
        let row = self.tables.get_mut(table).ok_or(Unmoved::Declined)?;
        let batch = row.batch().ok_or(Unmoved::Declined)?;
        let events = batch.len() as u64;
        row.batch = Some(move_rows(batch, tx_key, valid_times, basis_bytes, memory)?);
        // Patch only the receipt's order headers and encoded receipt body; _id, key and namespace stay shared.
        patch_receipt_table(&mut self.tables, tx_key, events, receipt_encoded, memory)?;
        // Construction also discards any segments cached under the provisional order.
        Ok(Self::new(tx_key, predecessor, self.tables)?)
    }

    /// Rebind a multi-table typed adapter batch, its `$places`/`$changes`/`$units` index tables, its receipt,
    /// and its derived `IndexDelta` entries in place, sharing every unchanged Arrow payload buffer.
    #[allow(clippy::too_many_arguments)]
    pub fn rebind_adapter_order(
        self,
        data_tables: &[TableRef],
        index_tables: &[TableRef],
        changes_tables: &[(&TableRef, &[usize])],
        tx_key: TransactionKey,
        predecessor: Option<TransactionKey>,
        old_position: u64,
        old_system_time: Timestamp,
        receipt_encoded: &[u8],
        basis_bytes: &[u8],
        lineage_keys: &rtdb_keys::lineage::LineageKeys,
        sliced_sections: &BTreeSet<rtdb_index::section::SectionKey>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        let named = data_tables.len() + index_tables.len() + changes_tables.len();
        // The last step hands on the labels and the index entries.
        let handed_on = Beside { labels: true, index: true, ..NOTHING };
        if !loses_nothing(self.beside(), handed_on)
            || !step::holds_named(self.tables.len(), named, self.tables.contains_key(&receipts))
        {
            return Ok(None);
        }
        let Some(Version(new_position)) = tx_key.version() else { return Ok(None) };
        let adapter = AdapterMove {
            receipts: &receipts,
            old_tx: self.tx_key().tx_id,
            tx_key,
            from_commit: Interval::new(tx_key.system_time, Timestamp::MAX)?,
            old_position: old_position.to_be_bytes(),
            new_position: new_position.to_be_bytes(),
            basis_bytes,
            lineage_keys,
            memory,
        };
        let tables = data_tables.iter().map(|t| (t, TableRebind::Data))
            .chain(index_tables.iter().map(|t| (t, TableRebind::Index)))
            .chain(changes_tables.iter().map(|(t, pos_offsets)| (*t, TableRebind::Changes { pos_offsets })));
        let old = Stamp { position: old_position, time: old_system_time.0 };
        let new = Stamp { position: new_position, time: tx_key.system_time.0 };
        settle(self.move_adapter_order(&adapter, tables, predecessor, (old, new), receipt_encoded, sliced_sections))
    }

    fn move_adapter_order<'t>(
        mut self, adapter: &AdapterMove<'_>, tables: impl Iterator<Item = (&'t TableRef, TableRebind<'t>)>,
        predecessor: Option<TransactionKey>, (old, new): (Stamp, Stamp), receipt_encoded: &[u8],
        sliced_sections: &BTreeSet<rtdb_index::section::SectionKey>,
    ) -> Moved<Self> {
        for (table, rebind) in tables {
            self.move_adapter_table(adapter, table, rebind)?;
        }
        // Preserve the receipt's existing within-commit ordinal while rebinding transaction id, time, and body.
        let ledger = self.tables.get(adapter.receipts).ok_or(Unmoved::Declined)?;
        let receipt_ordinal = self.receipt_ordinal(ledger).ok_or(Unmoved::Declined)?;
        patch_receipt_table(&mut self.tables, adapter.tx_key, receipt_ordinal, receipt_encoded, adapter.memory)?;
        self.restamp_index(old, new, sliced_sections)?;
        let labels = self.labels;
        let index = self.index;
        Ok(Self::new(adapter.tx_key, predecessor, self.tables)?.with_labels(labels).with_index(index))
    }

    fn move_adapter_table(&mut self, adapter: &AdapterMove<'_>, table: &TableRef, rebind: TableRebind<'_>) -> Moved<()> {
        keep(table != adapter.receipts)?;
        let row = self.tables.get_mut(table).ok_or(Unmoved::Declined)?;
        let batch = row.plain_batch().filter(|batch| !batch.is_empty()).ok_or(Unmoved::Declined)?;
        row.batch = Some(adapter.batch(table, batch, rebind)?);
        Ok(())
    }

    /// Patch derived IndexDelta entries (occupancy + non-temporal ordered/total sections) in place.
    fn restamp_index(&mut self, old: Stamp, new: Stamp, sliced_sections: &BTreeSet<rtdb_index::section::SectionKey>) -> Moved<()> {
        for (section_key, entries) in &mut self.index {
            let sliced = sliced_sections.contains(section_key);
            keep(entries.iter_mut().all(|entry| entry.restamp(old, new, sliced)))?;
        }
        Ok(())
    }

    /// Records the labels of the rows this batch writes, which its `rtdb$batches` row carries, as
    /// [`crate::persisted::batch_label`] names them.
    pub fn with_labels(mut self, mut labels: Vec<Vec<u8>>) -> Self {
        labels.sort();
        labels.dedup();
        self.labels = labels;
        self
    }
    pub fn labels(&self) -> &[Vec<u8>] { &self.labels }

    /// Records the tables this batch redeclares after their drop, which take a fresh oid as it is applied.
    pub fn with_renewed_tables(mut self, renewed: std::collections::BTreeSet<TableRef>) -> Self {
        self.renewed = renewed;
        self
    }

    /// Records the side-index declaration changes carried by this batch, in the order that they were made.
    pub fn with_index_changes(
        mut self,
        index_changes: Vec<((TableRef, String), SqlIndexEdit)>,
    ) -> Self {
        self.index_changes = index_changes;
        self
    }

    pub fn index_changes(&self) -> &[((TableRef, String), SqlIndexEdit)] {
        &self.index_changes
    }

    pub fn with_sql_tables(mut self, sql_tables: Vec<SqlTable>) -> Self {
        self.sql_tables = sql_tables;
        self
    }

    pub fn sql_tables(&self) -> &[SqlTable] { &self.sql_tables }

    /// Whether applying this batch renews a dropped table under a fresh oid.
    pub fn renews_tables(&self) -> bool { !self.renewed.is_empty() }

    /// Records the signed index entries this write derives (wave 46 I1): a key for every index of every typed table it
    /// writes, empty where it derives no entry, so the segment its rows go to holds a section of each.
    pub fn with_index(mut self, index: rtdb_index::section::IndexDelta) -> Self {
        self.index = index;
        self
    }

    pub fn index(&self) -> &rtdb_index::section::IndexDelta { &self.index }

    pub fn with_automatic_expiries(mut self, expiries: BTreeMap<crate::expiry_deadline::ExpiryDeadline, bool>) -> Self {
        self.automatic_expiries = expiries;
        self
    }

    pub fn automatic_expiries(&self) -> &BTreeMap<crate::expiry_deadline::ExpiryDeadline, bool> {
        &self.automatic_expiries
    }

    pub fn with_erased_series(mut self, places: std::collections::BTreeSet<(TableRef, Vec<u8>)>) -> Self {
        self.erased_series = places;
        self
    }

    pub fn erased_series(&self) -> &std::collections::BTreeSet<(TableRef, Vec<u8>)> { &self.erased_series }

    /// `catalog` with the oids, placements, and side-index declarations applying this batch updates.
    pub fn register_tables(&self, catalog: &rtdb_catalog::TableCatalog) -> Result<rtdb_catalog::TableCatalog> {
        let mut next = catalog
            .with_renewed_oids(&self.renewed)?
            .with_entries_for(self.tables.keys().cloned())?;
        for (table, write) in &self.tables {
            next.hold_placement(table, write.placement())?;
        }
        for ((table, name), change) in &self.index_changes {
            next = match change {
                SqlIndexEdit::Install(declaration) => next.with_index_declaration(declaration.clone())?,
                SqlIndexEdit::Drop => next.without_index_declaration(table, name),
            };
        }
        Ok(next)
    }

    /// Whether applying this batch may change `catalog`'s oids, placements or index declarations.
    pub fn registers_tables(&self, catalog: &rtdb_catalog::TableCatalog) -> bool {
        !self.renewed.is_empty() || !self.index_changes.is_empty()
            || self.tables.iter().any(|(table, write)| changes_catalog(
                catalog.entry(table).is_some(), write.placement().is_home(), catalog.placement(table) == write.placement(),
            ))
    }

    pub fn predecessor(&self) -> Option<TransactionKey> { self.order.previous() }
    pub fn tables(&self) -> &BTreeMap<TableRef, TableWrite> { &self.tables }

    /// Whether any staged table batch carries an erase event.
    pub fn has_erases(&self) -> bool {
        self.tables.values().any(|write| {
            write.batch().is_some_and(|batch| batch.headers().iter().any(|header| header.op == EventOp::Erase))
        })
    }

    /// Each erase event this batch stages, as its table, its iid and its event ordinal, in append order per table.
    pub fn erases(&self) -> Result<Vec<(TableRef, Iid, u64)>> {
        let mut erases = Vec::new();
        for (table, write) in &self.tables {
            let Some(batch) = write.batch() else { continue };
            for row in 0..batch.len() {
                let header = batch.header(row)?;
                if header.op == EventOp::Erase { erases.push((table.clone(), header.iid, header.ordinal())); }
            }
        }
        Ok(erases)
    }
    pub fn retained_batch_bytes(&self) -> u64 {
        self.tables.values().filter_map(TableWrite::batch)
            .fold(0u64, |total, batch| step::keep_bytes(total, batch.retained_bytes()))
    }
    pub fn row_count(&self) -> Result<u64> { self.tables.values().try_fold(0u64, |count, write| step::add_rows(count, write.row_count() as u64).ok_or_else(|| invalid("Transaction row count overflow"))) }

    pub fn staged_segments(&self) -> Result<&BTreeMap<TableRef, Arc<LiveTable>>> {
        if let Some(segments) = self.segments.get() { return Ok(segments); }
        let segments = self.tables.iter().map(|(table, write)| {
            let segment = LiveTable::new(table.clone(), TrieConfig::default())
                .append(write, self.tx_key().system_time)?;
            Ok((table.clone(), Arc::new(segment)))
        }).collect::<Result<_>>()?;
        Ok(self.segments.get_or_init(|| segments))
    }

    #[cfg(test)]
    pub fn assign_event_origins(mut self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.segments.take();
        let commit = rtdb_effects::entropy::random_uuid_bytes();
        // An origin's source coordinate is the batch's position now that the live index has no block numbering.
        let block = self.tx_key().version().ok_or_else(|| invalid("A transaction precedes the log"))?;
        let mut first = 0u64;
        for table in self.tables.values_mut() {
            let Some(batch) = &table.batch else { continue; };
            if batch.is_empty() { continue; }
            let last = first.checked_add(batch.len() as u64).ok_or_else(|| invalid("Event ordinal overflow"))?;
            if !batch.has_origin_column() {
                let origins = (first..last).map(|ordinal| Some(rtdb_storage_encoding::time::EventOrigin::at(commit, ordinal, block)));
                let resolved = rtdb_format::batch::append_origins(batch.funded(), origins, memory)?;
                let resolved = IndexBatch::from_funded_rows_of(resolved, std::iter::once(batch.as_ref()), memory)?;
                table.batch = Some(resolved);
            }
            first = last;
        }
        Ok(self)
    }
}

/// The headers of a table's events under a new transaction, which numbers them by their places.
fn renumber(headers: &mut [EventHeader], tx_key: TransactionKey) {
    for (ordinal, header) in headers.iter_mut().enumerate() {
        header.system_from = tx_key.system_time;
        header.position = Some(EventPosition { transaction: tx_key.tx_id, ordinal: ordinal as u64 });
    }
}

/// The rows of the one user table of a write under a new transaction, with other valid times where they are given.
fn move_rows(
    batch: &Arc<IndexBatch>, tx_key: TransactionKey, valid_times: Option<&[Interval]>, basis_bytes: Option<&[u8]>,
    memory: &Arc<MemoryBudget>,
) -> Moved<Arc<IndexBatch>> {
    let row_count = batch.len();
    keep(step::covers_rows(valid_times.map(<[Interval]>::len), row_count))?;
    let mut headers = batch.headers().to_vec();
    let puts = step::admits_act(act_of(headers.first().ok_or(Unmoved::Declined)?.op), false);
    renumber(&mut headers, tx_key);
    for (header, valid) in headers.iter_mut().zip(valid_times.into_iter().flatten()) { header.valid_time = *valid; }
    let mut columns = MovedColumns::of(batch)?;
    let valid_places = valid_times.map(|_| columns.valid_places()).transpose()?;
    let op_place = puts.then(|| columns.place("op")).transpose()?;

    let mut slab = RebindSlab::new(step::slab_capacity(row_count, 96));
    let positions = slab.push_positions(headers.iter().filter_map(|header| header.position));
    let system = slab.push_i64_uniform(row_count, tx_key.system_time.0);
    let valid_slices = valid_times.map(|valids| slab.push_valid_times(valids));
    keep(step::basis_agrees(puts, basis_bytes.is_some()))?;
    let plan = basis_bytes.map(|bytes| plan_basis(&mut slab, batch, row_count, bytes)).transpose()?;
    let (slab_buf, slab_owner) = slab.freeze(memory)?;
    columns.set_order(&slab_buf, slab_owner.as_ref(), positions, system)?;
    if let (Some(places), Some(slices)) = (valid_places, valid_slices) {
        columns.set_valid_times(&slab_buf, slab_owner.as_ref(), places, slices)?;
    }
    if let (Some(op), Some(plan)) = (op_place, plan) {
        columns.patch_basis(op, plan, row_count, &slab_buf, slab_owner, memory)?;
    }
    Ok(columns.rebuild(batch, headers, memory)?)
}

/// The columns of a batch that moves, and the places of those that state its order.
struct MovedColumns {
    schema: SchemaRef,
    columns: Vec<FundedColumn>,
    row_count: usize,
    position: usize,
    system_from: usize,
}

impl MovedColumns {
    fn of(batch: &IndexBatch) -> Result<Self> {
        let schema = Arc::clone(batch.funded().schema());
        let position = schema.index_of(rtdb_format::event::EVENT_POSITION_FIELD).map_err(invalid)?;
        let system_from = schema.index_of("_system_from").map_err(invalid)?;
        Ok(Self { schema, columns: batch.funded().columns().to_vec(), row_count: batch.len(), position, system_from })
    }

    fn place(&self, name: &str) -> Result<usize> { self.schema.index_of(name).map_err(invalid) }

    fn valid_places(&self) -> Result<(usize, usize)> { Ok((self.place("_valid_from")?, self.place("_valid_to")?)) }

    fn set(&mut self, name: &str, column: FundedColumn) -> Result<()> {
        let at = self.place(name)?;
        set_column(&mut self.columns, at, column)
    }

    /// Writes the positions and the system time, and gives back the column of the system time.
    fn set_order(
        &mut self, slab: &arrow_buffer::Buffer, owner: Option<&Arc<rtdb_columnar::FundedAllocation>>,
        positions: (usize, usize), system: (usize, usize),
    ) -> Result<FundedColumn> {
        set_column(&mut self.columns, self.position, slice_positions(slab, positions, owner.cloned())?)?;
        let system = slice_timestamps(slab, system, self.row_count, owner.cloned());
        set_column(&mut self.columns, self.system_from, system.clone())?;
        Ok(system)
    }

    fn set_valid_times(
        &mut self, slab: &arrow_buffer::Buffer, owner: Option<&Arc<rtdb_columnar::FundedAllocation>>,
        (from, to): (usize, usize), (from_slice, to_slice): ((usize, usize), (usize, usize)),
    ) -> Result<()> {
        set_column(&mut self.columns, from, slice_timestamps(slab, from_slice, self.row_count, owner.cloned()))?;
        set_column(&mut self.columns, to, slice_timestamps(slab, to_slice, self.row_count, owner.cloned()))
    }

    fn patch_basis(
        &mut self, op: usize, plan: BasisPlan<'_>, puts: usize, slab: &arrow_buffer::Buffer,
        owner: Option<Arc<rtdb_columnar::FundedAllocation>>, memory: &Arc<MemoryBudget>,
    ) -> Moved<()> {
        let patched = patch_put_written_basis_slab(column_at(&self.columns, op)?, plan, puts, slab, owner, memory)?;
        Ok(set_column(&mut self.columns, op, patched)?)
    }

    fn rebuild(self, original: &IndexBatch, headers: Vec<EventHeader>, memory: &Arc<MemoryBudget>) -> Result<Arc<IndexBatch>> {
        IndexBatch::from_rebound(original, FundedBatch::from_columns(self.schema, self.columns, self.row_count)?, headers, memory)
    }
}

/// What the tables of an adapter's write share when they move.
struct AdapterMove<'a> {
    receipts: &'a TableRef,
    old_tx: TxId,
    tx_key: TransactionKey,
    /// The valid time of an index row, from the commit on.
    from_commit: Interval,
    old_position: [u8; 8],
    new_position: [u8; 8],
    basis_bytes: &'a [u8],
    lineage_keys: &'a rtdb_keys::lineage::LineageKeys,
    memory: &'a Arc<MemoryBudget>,
}

/// One table's rows with their order rewritten, before the columns that only its kind has.
struct MovedRows {
    headers: Vec<EventHeader>,
    columns: MovedColumns,
    slab: RebindSlab,
    positions: (usize, usize),
    system: (usize, usize),
}

impl AdapterMove<'_> {
    fn batch(&self, table: &TableRef, batch: &Arc<IndexBatch>, rebind: TableRebind<'_>) -> Moved<Arc<IndexBatch>> {
        let rows = self.reorder(batch)?;
        match rebind {
            TableRebind::Data => self.data(batch, rows),
            TableRebind::Index => self.index(batch, rows),
            TableRebind::Changes { pos_offsets } => self.changes(table, batch, rows, pos_offsets),
        }
    }

    /// Each event keeps its ordinal under the new transaction.
    fn reorder(&self, batch: &IndexBatch) -> Moved<MovedRows> {
        let mut headers = batch.headers().to_vec();
        for header in &mut headers {
            let ordinal = ordinal_in(header, self.old_tx).ok_or(Unmoved::Declined)?;
            header.position = Some(EventPosition { transaction: self.tx_key.tx_id, ordinal });
            header.system_from = self.tx_key.system_time;
        }
        let mut slab = RebindSlab::new(step::slab_capacity(batch.len(), 128));
        let positions = slab.push_positions(headers.iter().filter_map(|header| header.position));
        let system = slab.push_i64_uniform(batch.len(), self.tx_key.system_time.0);
        Ok(MovedRows { headers, columns: MovedColumns::of(batch)?, slab, positions, system })
    }

    fn data(&self, batch: &IndexBatch, rows: MovedRows) -> Moved<Arc<IndexBatch>> {
        let MovedRows { headers, mut columns, mut slab, positions, system } = rows;
        keep(headers.iter().all(|header| step::admits_act(act_of(header.op), true)))?;
        let puts = headers.iter().filter(|header| step::admits_act(act_of(header.op), false)).count();
        let plan = (puts > 0).then(|| plan_basis(&mut slab, batch, puts, self.basis_bytes)).transpose()?;
        let (slab_buf, slab_owner) = slab.freeze(self.memory)?;
        columns.set_order(&slab_buf, slab_owner.as_ref(), positions, system)?;
        if let Some(plan) = plan {
            columns.patch_basis(columns.place("op")?, plan, puts, &slab_buf, slab_owner, self.memory)?;
        }
        Ok(columns.rebuild(batch, headers, self.memory)?)
    }

    /// Index rows are puts that hold from the commit on.
    fn hold_from_commit(&self, headers: &mut [EventHeader]) -> Moved<()> {
        keep(headers.iter().all(|header| step::admits_act(act_of(header.op), false)))?;
        for header in headers { header.valid_time = self.from_commit; }
        Ok(())
    }

    fn index(&self, batch: &IndexBatch, rows: MovedRows) -> Moved<Arc<IndexBatch>> {
        let MovedRows { mut headers, mut columns, mut slab, positions, system } = rows;
        self.hold_from_commit(&mut headers)?;
        let plan = plan_basis(&mut slab, batch, headers.len(), self.basis_bytes)?;
        let (slab_buf, slab_owner) = slab.freeze(self.memory)?;
        let from = columns.set_order(&slab_buf, slab_owner.as_ref(), positions, system)?;
        columns.set("_valid_from", from)?;
        columns.patch_basis(columns.place("op")?, plan, headers.len(), &slab_buf, slab_owner, self.memory)?;
        Ok(columns.rebuild(batch, headers, self.memory)?)
    }

    fn changes(&self, table: &TableRef, batch: &IndexBatch, rows: MovedRows, pos_offsets: &[usize]) -> Moved<Arc<IndexBatch>> {
        let MovedRows { mut headers, mut columns, mut slab, positions, system } = rows;
        keep(step::covers_rows(Some(pos_offsets.len()), headers.len()))?;
        self.hold_from_commit(&mut headers)?;
        let op = columns.place("op")?;
        let original_op = column_at(&columns.columns, op)?.clone();
        let put = PutChild::of(&original_op, headers.len())?;
        let id_slot = put.slot("_id")?;
        let id_array = put.array.column(id_slot).as_any().downcast_ref::<arrow_array::BinaryArray>().ok_or(Unmoved::Declined)?;
        let basis_slot = put.slot(rtdb_schema_vocab::SystemColumn::WrittenBasis.name())?;
        keep(batch.put_types().get(rtdb_schema_vocab::SystemColumn::WrittenBasis.name()).is_some())?;
        let (iids, ids) = self.change_ids(table, id_array, pos_offsets, &mut headers, &mut slab)?;
        let id_slices = slab.push_binaries(ids.iter().map(Vec::as_slice))?;
        let plan = plan_basis(&mut slab, batch, headers.len(), self.basis_bytes)?;

        let (slab_buf, slab_owner) = slab.freeze(self.memory)?;
        let from = columns.set_order(&slab_buf, slab_owner.as_ref(), positions, system)?;
        columns.set("_valid_from", from)?;
        columns.set("_iid", slice_iids(&slab_buf, iids, slab_owner.clone())?)?;
        let id_column = slice_binary(&slab_buf, id_slices, headers.len())?;
        let (held, basis_column) = basis_column(&original_op, plan, headers.len(), &slab_buf, self.memory)?;
        let patched = patch_put_struct_column(&held, &[(id_slot, id_column), (basis_slot, basis_column)], slab_owner)?;
        set_column(&mut columns.columns, op, patched)?;
        Ok(columns.rebuild(batch, headers, self.memory)?)
    }

    /// Writes the new position into each `_id` of a `$changes` table, and the iid of the new `_id` into the header and the slab.
    fn change_ids(
        &self, table: &TableRef, old_ids: &arrow_array::BinaryArray, pos_offsets: &[usize], headers: &mut [EventHeader],
        slab: &mut RebindSlab,
    ) -> Moved<((usize, usize), Vec<Vec<u8>>)> {
        let table_iids = self.lineage_keys.table(table);
        let mut ids = Vec::with_capacity(headers.len());
        slab.align8();
        let start = slab.bytes.len();
        for (row, (header, &pos_offset)) in headers.iter_mut().zip(pos_offsets).enumerate() {
            let id = self.change_id(old_ids.value(row), pos_offset)?;
            header.iid = table_iids.of(&EntityId::Binary(id.clone()));
            slab.bytes.extend_from_slice(&header.iid.0);
            ids.push(id);
        }
        Ok(((start, slab.bytes.len() - start), ids))
    }

    fn change_id(&self, old: &[u8], pos_offset: usize) -> Moved<Vec<u8>> {
        let mut id = old.to_vec();
        let position = id.get_mut(pos_offset..).and_then(|tail| tail.first_chunk_mut::<8>()).ok_or(Unmoved::Declined)?;
        keep(*position == self.old_position)?;
        *position = self.new_position;
        Ok(id)
    }
}

type BinarySlices = ((usize, usize), (usize, usize));

enum BasisPlan<'a> {
    Slab(BinarySlices),
    Generic(&'a LogicalType, &'a [u8]),
}

/// Where the basis of `puts` rows comes from: a binary one from the slab, any other from a column of its own.
fn plan_basis<'a>(slab: &mut RebindSlab, batch: &'a IndexBatch, puts: usize, basis_bytes: &'a [u8]) -> Moved<BasisPlan<'a>> {
    let ty = batch.put_types().get(rtdb_schema_vocab::SystemColumn::WrittenBasis.name()).ok_or(Unmoved::Declined)?;
    Ok(if *ty == LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary) {
        BasisPlan::Slab(slab.push_binary_uniform(puts, basis_bytes)?)
    } else {
        BasisPlan::Generic(ty, basis_bytes)
    })
}

/// The basis of `rows` rows, and `op` with what a basis outside the slab holds.
fn basis_column(
    op: &FundedColumn, plan: BasisPlan<'_>, rows: usize, slab: &arrow_buffer::Buffer, memory: &Arc<MemoryBudget>,
) -> Result<(FundedColumn, ArrayRef)> {
    match plan {
        BasisPlan::Slab(slices) => Ok((op.clone(), slice_binary(slab, slices, rows)?)),
        BasisPlan::Generic(ty, bytes) => {
            let value = Value::Binary(bytes.to_vec());
            let column = rtdb_columnar::copy_funded_column_refs(ty, &vec![&value; rows], memory)?;
            let held = column.owners().iter().fold(op.clone(), |held, owner| {
                held.with_replaced_array(Arc::clone(held.array()), Some(Arc::clone(owner)))
            });
            Ok((held, Arc::clone(column.array())))
        }
    }
}

/// Packs all newly patched Arrow buffers for a single rebound table into one 64-byte-aligned funded slab,
/// requiring a single `MemoryReservation` and single `Arc<FundedAllocation>` per table.
struct RebindSlab {
    bytes: Vec<u8>,
}

impl RebindSlab {
    fn new(capacity: usize) -> Self {
        Self { bytes: Vec::with_capacity(capacity) }
    }

    fn align8(&mut self) {
        let len = self.bytes.len();
        self.bytes.resize(len + slab_step::padding(len), 0);
    }

    fn push_i64_uniform(&mut self, count: usize, value: i64) -> (usize, usize) {
        self.align8();
        let offset = self.bytes.len();
        let bytes = value.to_ne_bytes();
        for _ in 0..count {
            self.bytes.extend_from_slice(&bytes);
        }
        (offset, count * 8)
    }

    fn push_i64s(&mut self, values: impl Iterator<Item = i64>) -> (usize, usize) {
        self.align8();
        let offset = self.bytes.len();
        for value in values {
            self.bytes.extend_from_slice(&value.to_ne_bytes());
        }
        (offset, self.bytes.len() - offset)
    }

    /// The lower bounds, then the upper bounds.
    fn push_valid_times(&mut self, valids: &[Interval]) -> ((usize, usize), (usize, usize)) {
        let lower = self.push_i64s(valids.iter().map(|valid| valid.lower().0));
        let upper = self.push_i64s(valids.iter().map(|valid| valid.upper().0));
        (lower, upper)
    }

    fn push_positions(&mut self, positions: impl Iterator<Item = EventPosition>) -> (usize, usize) {
        self.align8();
        let offset = self.bytes.len();
        for position in positions {
            self.bytes.extend_from_slice(&position.to_bytes());
        }
        (offset, self.bytes.len() - offset)
    }

    fn push_binary_uniform(&mut self, count: usize, value: &[u8]) -> Result<BinarySlices> {
        self.push_binaries(std::iter::repeat_n(value, count))
    }

    fn push_binaries<'v>(&mut self, values: impl Iterator<Item = &'v [u8]> + Clone) -> Result<BinarySlices> {
        self.align8();
        let off_start = self.bytes.len();
        let mut cursor = 0i32;
        self.bytes.extend_from_slice(&cursor.to_ne_bytes());
        for value in values.clone() {
            cursor = slab_step::cell_end(cursor, value.len()).ok_or_else(|| invalid("Patched binary column exceeds i32 offsets"))?;
            self.bytes.extend_from_slice(&cursor.to_ne_bytes());
        }
        let off_len = self.bytes.len() - off_start;
        self.align8();
        let val_start = self.bytes.len();
        for value in values {
            self.bytes.extend_from_slice(value);
        }
        let val_len = self.bytes.len() - val_start;
        Ok(((off_start, off_len), (val_start, val_len)))
    }

    fn freeze(self, memory: &Arc<MemoryBudget>) -> Result<(arrow_buffer::Buffer, Option<Arc<rtdb_columnar::FundedAllocation>>)> {
        use rtdb_budget::credit::try_funded_vec_with_capacity;
        use rtdb_columnar::{AlignedBlock64, FundedAllocation};

        let byte_len = self.bytes.len();
        let num_blocks = step::blocks_of(byte_len);
        let credit = Credit::with_chunk(memory, 0);
        let mut blocks = try_funded_vec_with_capacity::<AlignedBlock64>(num_blocks, credit.allocator())?;
        for chunk in self.bytes.chunks(64) {
            let mut block = AlignedBlock64([0u8; 64]);
            block.0.split_at_mut(chunk.len()).0.copy_from_slice(chunk);
            blocks.push(block);
        }
        Ok(FundedAllocation::from_aligned_blocks(blocks, byte_len, None))
    }
}

fn slice_positions(
    slab: &arrow_buffer::Buffer,
    (offset, len): (usize, usize),
    owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
) -> Result<FundedColumn> {
    use arrow_array::FixedSizeBinaryArray;

    let array = FixedSizeBinaryArray::try_new(
        EventPosition::WIDTH,
        slab.slice_with_length(offset, len),
        None,
    ).map_err(invalid)?;
    Ok(FundedColumn::from_funded_copies(Arc::new(array), owner))
}

fn slice_iids(
    slab: &arrow_buffer::Buffer, (offset, len): (usize, usize), owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
) -> Result<FundedColumn> {
    let array = arrow_array::FixedSizeBinaryArray::try_new(16, slab.slice_with_length(offset, len), None).map_err(invalid)?;
    Ok(FundedColumn::from_funded_copies(Arc::new(array), owner))
}

fn slice_timestamps(
    slab: &arrow_buffer::Buffer,
    (offset, len): (usize, usize),
    row_count: usize,
    owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
) -> FundedColumn {
    use arrow_array::TimestampMicrosecondArray;
    use arrow_buffer::ScalarBuffer;

    let scalar = ScalarBuffer::<i64>::new(slab.slice_with_length(offset, len), 0, row_count);
    let array = TimestampMicrosecondArray::new(scalar, None).with_timezone("UTC");
    FundedColumn::from_funded_copies(Arc::new(array), owner)
}

fn slice_binary(
    slab: &arrow_buffer::Buffer,
    ((off_start, off_len), (val_start, val_len)): BinarySlices,
    row_count: usize,
) -> Result<ArrayRef> {
    use arrow_array::BinaryArray;
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};

    let offsets = OffsetBuffer::new(ScalarBuffer::<i32>::new(
        slab.slice_with_length(off_start, off_len),
        0,
        row_count + 1,
    ));
    let values = slab.slice_with_length(val_start, val_len);
    let array = BinaryArray::try_new(offsets, values, None).map_err(invalid)?;
    Ok(Arc::new(array))
}

/// The column a schema placed at `at`.
fn column_at(columns: &[FundedColumn], at: usize) -> Result<&FundedColumn> {
    columns.get(at).ok_or_else(|| invalid("A staged batch has no column where its schema places one"))
}

fn set_column(columns: &mut [FundedColumn], at: usize, column: FundedColumn) -> Result<()> {
    *columns.get_mut(at).ok_or_else(|| invalid("A staged batch has no column where its schema places one"))? = column;
    Ok(())
}

/// The struct of the puts in the union column `op`.
struct PutChild<'a> {
    union: &'a UnionArray,
    fields: &'a arrow_schema::UnionFields,
    /// Its place among the children of the union.
    index: usize,
    array: &'a StructArray,
}

impl<'a> PutChild<'a> {
    fn find(op: &'a FundedColumn) -> Option<Self> {
        let union = op.array().as_any().downcast_ref::<UnionArray>()?;
        let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return None };
        let (index, (tag, _)) = fields.iter().enumerate().find(|(_, (_, field))| field.name() == "put")?;
        Some(Self { union, fields, index, array: union.child(tag).as_any().downcast_ref::<StructArray>()? })
    }

    /// The puts of `op`, which has `rows` of them.
    fn of(op: &'a FundedColumn, rows: usize) -> Moved<Self> {
        let put = Self::find(op).ok_or(Unmoved::Declined)?;
        keep(step::covers_rows(Some(put.array.len()), rows))?;
        Ok(put)
    }

    fn slot(&self, name: &str) -> Moved<usize> {
        self.array.fields().iter().position(|field| field.name() == name).ok_or(Unmoved::Declined)
    }

    /// The children of the union, with `put` in the place of this one.
    fn beside(&self, put: &ArrayRef) -> Vec<ArrayRef> {
        self.fields.iter().enumerate()
            .map(|(at, (tag, _))| Arc::clone(if at == self.index { put } else { self.union.child(tag) }))
            .collect()
    }
}

fn patch_put_struct_column(
    original_op: &FundedColumn,
    replacements: &[(usize, ArrayRef)],
    slab_owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
) -> Moved<FundedColumn> {
    let put = PutChild::find(original_op).ok_or(Unmoved::Declined)?;
    let mut put_arrays = put.array.columns().to_vec();
    for (slot, replacement) in replacements {
        *put_arrays.get_mut(*slot).ok_or_else(|| invalid("A put has no column for its replacement"))? = Arc::clone(replacement);
    }
    let new_put: ArrayRef = Arc::new(
        StructArray::try_new(put.array.fields().clone(), put_arrays, put.array.nulls().cloned()).map_err(invalid)?,
    );
    let new_union = UnionArray::try_new(
        put.fields.clone(),
        put.union.type_ids().clone(),
        put.union.offsets().cloned(),
        put.beside(&new_put),
    ).map_err(invalid)?;
    Ok(original_op.with_replaced_array(Arc::new(new_union), slab_owner))
}

fn patch_put_written_basis_slab(
    original_op: &FundedColumn,
    plan: BasisPlan<'_>,
    put_count: usize,
    slab: &arrow_buffer::Buffer,
    slab_owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
    memory: &Arc<MemoryBudget>,
) -> Moved<FundedColumn> {
    let slot = PutChild::of(original_op, put_count)?.slot(rtdb_schema_vocab::SystemColumn::WrittenBasis.name())?;
    // Only a basis from the slab keeps the slab.
    let slab_owner = slab_owner.filter(|_| matches!(plan, BasisPlan::Slab(_)));
    let (held, basis) = basis_column(original_op, plan, put_count, slab, memory)?;
    patch_put_struct_column(&held, &[(slot, basis)], slab_owner)
}

fn patch_receipt_table(
    tables: &mut BTreeMap<TableRef, TableWrite>,
    tx_key: TransactionKey,
    ordinal: u64,
    receipt_encoded: &[u8],
    memory: &Arc<MemoryBudget>,
) -> Moved<()> {
    use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, receipts_table};

    let ledger = tables.get_mut(&receipts_table()).ok_or(Unmoved::Declined)?;
    let original = ledger.batch().ok_or(Unmoved::Declined)?;
    let mut receipt_header = original.header(0)?;
    let receipt_position = EventPosition { transaction: tx_key.tx_id, ordinal };
    receipt_header.system_from = tx_key.system_time;
    receipt_header.position = Some(receipt_position);
    let receipt_schema = Arc::clone(original.funded().schema());
    let mut receipt_columns = original.funded().columns().to_vec();
    let receipt_op = receipt_schema.index_of("op").map_err(invalid)?;
    let original_op = column_at(&receipt_columns, receipt_op)?;
    let slot = PutChild::find(original_op).ok_or(Unmoved::Declined)?.slot(RECEIPT_BODY)?;

    let mut slab = RebindSlab::new(step::slab_capacity(receipt_encoded.len(), 1));
    let pos_slice = slab.push_positions(std::iter::once(receipt_position));
    let sys_slice = slab.push_i64_uniform(1, tx_key.system_time.0);
    let body_slices = slab.push_binary_uniform(1, receipt_encoded)?;
    let (slab_buf, slab_owner) = slab.freeze(memory)?;

    let body_array = slice_binary(&slab_buf, body_slices, 1)?;
    let new_receipt_op = patch_put_struct_column(original_op, &[(slot, body_array)], slab_owner.clone())?;
    set_column(&mut receipt_columns, receipt_schema.index_of(rtdb_format::event::EVENT_POSITION_FIELD).map_err(invalid)?, slice_positions(&slab_buf, pos_slice, slab_owner.clone())?)?;
    set_column(&mut receipt_columns, receipt_schema.index_of("_system_from").map_err(invalid)?, slice_timestamps(&slab_buf, sys_slice, 1, slab_owner))?;
    set_column(&mut receipt_columns, receipt_op, new_receipt_op)?;
    let receipt_funded = FundedBatch::from_columns(receipt_schema, receipt_columns, 1)?;
    ledger.batch = Some(IndexBatch::from_rebound(original, receipt_funded, vec![receipt_header], memory)?);
    Ok(())
}
