use super::*;

#[derive(Clone, Debug)]
pub struct TableWrite {
    pub(super) column_types: StructFields<LogicalType>,
    pub(super) declared_columns: StructFields<LogicalType>,
    pub(super) batch: Option<Arc<IndexBatch>>,
    /// The placement class this write declares for its table (SHARD-v1 §7); `Home` declares none.
    pub(super) placement: rtdb_value::id::PlacementClass,
}
impl TableWrite {
    pub fn new(column_types: StructFields<LogicalType>, batch: Option<Arc<IndexBatch>>) -> Self {
        let column_types = match &batch { Some(batch) => declare_column_types(batch.put_types(), &column_types), None => column_types };
        Self { column_types, declared_columns: StructFields::new(), batch, placement: rtdb_value::id::PlacementClass::Home }
    }
    /// This write declaring its table placed by `placement`, which registering it folds into the table catalog.
    pub fn with_placement(mut self, placement: rtdb_value::id::PlacementClass) -> Self {
        self.placement = placement;
        self
    }
    pub fn placement(&self) -> &rtdb_value::id::PlacementClass { &self.placement }
    pub fn with_declarations(mut self, declared_columns: StructFields<LogicalType>) -> Self {
        if !declared_columns.is_empty() { self.column_types = declare_column_types(&self.column_types, &declared_columns); }
        self.declared_columns = declared_columns;
        self
    }
    pub fn declared_columns(&self) -> &StructFields<LogicalType> { &self.declared_columns }
    pub fn column_types(&self) -> &StructFields<LogicalType> { &self.column_types }
    pub fn batch(&self) -> Option<&Arc<IndexBatch>> { self.batch.as_ref() }
    pub fn row_count(&self) -> usize { self.batch.as_ref().map_or(0, |batch| batch.len()) }
}

#[derive(Clone, Debug)]
pub enum SqlIndexEdit {
    Install(rtdb_format::derived::IndexDeclaration),
    Prepare(crate::side_index_stage::SideIndexStage),
    Drop,
}

#[derive(Clone, Debug)]
pub struct StagedWrite {
    pub(super) tx_key: TransactionKey,
    pub(super) predecessor: Option<TransactionKey>,
    pub(super) tables: BTreeMap<TableRef, TableWrite>,
    pub(super) labels: Vec<Vec<u8>>,
    pub(super) renewed: std::collections::BTreeSet<TableRef>,
    /// SQL index edits of this batch, keyed by table and name.
    pub(super) index_changes: BTreeMap<(TableRef, String), SqlIndexEdit>,
    /// The signed index entries this write derives, which applying it adds to the head sections.
    pub(super) index: rtdb_index::section::IndexDelta,
    /// The automatic row deadline changes for this ordered write's head reservation.
    pub(super) automatic_expiries: BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool>,
    pub(super) segments: OnceLock<BTreeMap<TableRef, Arc<LiveTable>>>,
}
impl StagedWrite {
    pub fn new(tx_key: TransactionKey, predecessor: Option<TransactionKey>, tables: BTreeMap<TableRef, TableWrite>) -> Result<Self> {
        if predecessor.is_some_and(|previous| previous.tx_id >= tx_key.tx_id || previous.system_time > tx_key.system_time) {
            return Err(invalid("Transaction key does not advance its predecessor"));
        }
        for write in tables.values() {
            if let Some(batch) = write.batch() {
                if !batch.has_system_time(tx_key.system_time) {
                    return Err(invalid("Staged event has another transaction's system time"));
                }
                if batch.view().has_entity_keys() || batch.view().has_commit_positions() {
                    return Err(invalid("Staged events have a retired event layout"));
                }
            }
        }
        Ok(Self {
            tx_key,
            predecessor,
            tables,
            labels: Vec::new(),
            renewed: Default::default(),
            index_changes: BTreeMap::new(),
            index: BTreeMap::new(),
            automatic_expiries: BTreeMap::new(),
            segments: OnceLock::new(),
        })
    }
    pub fn tx_key(&self) -> TransactionKey { self.tx_key }

    /// Only a single application event and its receipt have a bounded order patch.
    /// The caller checks the request, table definition and transaction sections.
    pub fn can_rebind_order(&self, table: &TableRef) -> bool {
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        self.tables.len() == 2 && *table != receipts && self.labels.is_empty() && self.renewed.is_empty()
            && self.index_changes.is_empty() && self.index.is_empty() && self.automatic_expiries.is_empty()
            && [table, &receipts].into_iter().enumerate().all(|(ordinal, name)| {
                let Some(write) = self.tables.get(name) else { return false };
                let Some(batch) = write.batch() else { return false };
                let [header] = batch.headers() else { return false };
                write.placement.is_home() && write.declared_columns.is_empty() && !batch.view().has_origin_column()
                    && header.position == Some(EventPosition { transaction: self.tx_key.tx_id, ordinal: ordinal as u64 })
                    && (header.op == EventOp::Put || (ordinal == 0 && header.op == EventOp::Delete))
            })
    }

    /// Keep the application payload buffers. The receipt body is variable length and must be encoded anew.
    #[allow(clippy::too_many_arguments)]
    pub fn rebind_order(
        mut self, table: &TableRef, tx_key: TransactionKey, predecessor: Option<TransactionKey>,
        valid_time: Option<Interval>, receipt: StructFields<Value>, basis: Option<&Value>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        use arrow_array::{TimestampMicrosecondArray, builder::FixedSizeBinaryBuilder};
        use rtdb_fold_core::temporal::time_map::{receipts_columns, receipts_table};

        if !self.can_rebind_order(table) { return Ok(None); }
        let Some(row) = self.tables.get_mut(table) else { return Ok(None) };
        let Some(batch) = row.batch() else { return Ok(None) };
        let mut header = batch.header(0)?;
        header.system_from = tx_key.system_time;
        let position = EventPosition { transaction: tx_key.tx_id, ordinal: 0 };
        header.position = Some(position);
        let schema = batch.arrow().schema();
        let mut columns = batch.arrow().columns().to_vec();
        // Both event header columns have fixed width. Adopt the same transport charge as the original layout.
        let charge = memory.reserve(batch.funded().retained_bytes())?;
        let mut positions = FixedSizeBinaryBuilder::with_capacity(1, EventPosition::WIDTH);
        positions.append_value(position.to_bytes()).map_err(invalid)?;
        columns[schema.index_of(rtdb_format::event::EVENT_POSITION_FIELD).map_err(invalid)?] = Arc::new(positions.finish());
        columns[schema.index_of("_system_from").map_err(invalid)?] =
            Arc::new(TimestampMicrosecondArray::from(vec![tx_key.system_time.0]).with_timezone("UTC"));
        if let Some(valid) = valid_time {
            header.valid_time = valid;
            columns[schema.index_of("_valid_from").map_err(invalid)?] =
                Arc::new(TimestampMicrosecondArray::from(vec![valid.lower().0]).with_timezone("UTC"));
            columns[schema.index_of("_valid_to").map_err(invalid)?] =
                Arc::new(TimestampMicrosecondArray::from(vec![valid.upper().0]).with_timezone("UTC"));
        }
        if header.op == EventOp::Put {
            let Some(basis) = basis else { return Ok(None) };
            let op = schema.index_of("op").map_err(invalid)?;
            let Some(union) = columns[op].as_any().downcast_ref::<UnionArray>() else { return Ok(None) };
            let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(None) };
            let Some((index, (tag, _))) = fields.iter().enumerate().find(|(_, (_, field))| field.name() == "put")
                else { return Ok(None) };
            let Some(put) = union.child(tag).as_any().downcast_ref::<StructArray>() else { return Ok(None) };
            let name = rtdb_format::SystemColumn::WrittenBasis.name();
            let Some(slot) = put.fields().iter().position(|field| field.name() == name) else { return Ok(None) };
            let Some(ty) = batch.put_types().get(name) else { return Ok(None) };
            let mut cells = put.columns().to_vec();
            cells[slot] = Arc::clone(rtdb_columnar::copy_funded_column_refs(ty, &[basis], memory)?.array());
            let mut children = fields.iter().map(|(id, _)| Arc::clone(union.child(id))).collect::<Vec<_>>();
            children[index] = Arc::new(StructArray::try_new(put.fields().clone(), cells, put.nulls().cloned()).map_err(invalid)?);
            columns[op] = Arc::new(UnionArray::try_new(fields.clone(), union.type_ids().clone(), union.offsets().cloned(), children)
                .map_err(invalid)?);
        } else if basis.is_some() {
            return Ok(None);
        }
        let arrow = RecordBatch::try_new(schema, columns).map_err(invalid)?;
        let funded = FundedBatch::admit_transport(arrow, charge, None)?;
        row.batch = Some(IndexBatch::from_written_headers(funded, vec![header], memory)?);

        let Some(ledger) = self.tables.get_mut(&receipts_table()) else { return Ok(None) };
        let Some(original) = ledger.batch() else { return Ok(None) };
        let event = StoredEvent {
            iid: original.header(0)?.iid, position: Some(EventPosition { transaction: tx_key.tx_id, ordinal: 1 }),
            system_from: tx_key.system_time, valid_time: Interval::ALL, operation: StoredOperation::Put(receipt),
            admission: None, origin: None, entity_key: None, commit_position: 0, recency: None,
        };
        ledger.batch = Some(IndexBatch::copy_events(&[event], &receipts_columns(), memory)?);
        // Construction also discards any segments cached under the provisional order.
        Self::new(tx_key, predecessor, self.tables).map(Some)
    }

    /// Records the labels of the rows this batch writes, which its `rtdb$batches` row carries.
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

    /// Records the side-index declaration changes (`Some` = declare/update, `None` = drop) carried by this batch.
    pub fn with_index_changes(
        mut self,
        index_changes: BTreeMap<(TableRef, String), SqlIndexEdit>,
    ) -> Self {
        self.index_changes = index_changes;
        self
    }

    pub fn index_changes(&self) -> &BTreeMap<(TableRef, String), SqlIndexEdit> {
        &self.index_changes
    }

    /// Whether applying this batch renews a dropped table under a fresh oid.
    pub fn renews_tables(&self) -> bool { !self.renewed.is_empty() }

    /// Records the signed index entries this write derives (wave 46 I1): a key for every index of every typed table it
    /// writes, empty where it derives no entry, so the segment its rows go to holds a section of each.
    pub fn with_index(mut self, index: rtdb_index::section::IndexDelta) -> Self {
        self.index = index;
        self
    }

    pub fn index(&self) -> &rtdb_index::section::IndexDelta { &self.index }

    pub fn with_automatic_expiries(mut self, expiries: BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool>) -> Self {
        self.automatic_expiries = expiries;
        self
    }

    pub fn automatic_expiries(&self) -> &BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool> {
        &self.automatic_expiries
    }

    /// `catalog` with the oids, placements, and side-index declarations applying this batch updates.
    pub fn register_tables(&self, catalog: &rtdb_catalog::TableCatalog) -> Result<rtdb_catalog::TableCatalog> {
        let mut next = catalog
            .with_renewed_oids(&self.renewed)?
            .with_entries_for(self.tables.keys().cloned())?;
        for (table, write) in &self.tables {
            next = next.with_placement(table, write.placement())?;
        }
        for ((table, name), change) in &self.index_changes {
            next = match change {
                SqlIndexEdit::Install(declaration) => next.with_index_declaration(declaration.clone())?,
                SqlIndexEdit::Prepare(_) => continue,
                SqlIndexEdit::Drop => next.without_index_declaration(table, name),
            };
        }
        Ok(next)
    }

    /// Whether applying this batch may change `catalog`'s oids, placements or index declarations.
    pub fn registers_tables(&self, catalog: &rtdb_catalog::TableCatalog) -> bool {
        !self.renewed.is_empty() || !self.index_changes.is_empty()
            || self.tables.iter().any(|(table, write)| catalog.entry(table).is_none()
                || (!write.placement().is_home() && catalog.placement(table) != write.placement()))
    }

    pub fn predecessor(&self) -> Option<TransactionKey> { self.predecessor }
    pub fn tables(&self) -> &BTreeMap<TableRef, TableWrite> { &self.tables }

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
            .fold(0u64, |total, batch| total.saturating_add(batch.retained_bytes()))
    }
    pub fn row_count(&self) -> Result<u64> { self.tables.values().try_fold(0u64, |count, write| count.checked_add(write.row_count() as u64).ok_or_else(|| invalid("Transaction row count overflow"))) }

    pub fn staged_segments(&self) -> Result<&BTreeMap<TableRef, Arc<LiveTable>>> {
        if let Some(segments) = self.segments.get() { return Ok(segments); }
        let segments = self.tables.iter().map(|(table, write)| {
            let segment = LiveTable::new(table.clone(), TrieConfig::default())
                .append(write, self.tx_key.system_time)?;
            Ok((table.clone(), Arc::new(segment)))
        }).collect::<Result<_>>()?;
        Ok(self.segments.get_or_init(|| segments))
    }

    /// Attach sealed application tables to the order-assigned transaction metadata.
    /// Both stages belong to the same assigned source transaction and durable predecessor.
    pub fn install_prepared_generation(&mut self, prepared: Self, memory: &Arc<MemoryBudget>) -> Result<()> {
        let coordinates = |key: TransactionKey| (key.tx_id.0, key.system_time.0);
        if !same_stage_order(
            self.predecessor.map(coordinates), prepared.predecessor.map(coordinates),
            coordinates(self.tx_key), coordinates(prepared.tx_key),
        ) || prepared.tables.keys().any(|table| self.tables.contains_key(table))
        {
            return Err(invalid("Prepared generation differs from the ordered transaction"));
        }
        let effect_count = prepared.row_count()?;
        // Index entries name their versions by event ordinal, which installing shifts: a write deriving any is staged whole.
        if !self.index.is_empty() || !prepared.index.is_empty() {
            return Err(invalid("A prepared generation shifts the ordinals its index entries name"));
        }
        self.segments.take();
        self.shift_event_ordinals(effect_count, memory)?;
        self.tables.extend(prepared.tables);
        Ok(())
    }

    pub(super) fn shift_event_ordinals(&mut self, shift: u64, memory: &Arc<MemoryBudget>) -> Result<()> {
        let original = self.tx_key.tx_id;
        for write in self.tables.values_mut() {
            let Some(batch) = &write.batch else { continue; };
            if batch.is_empty() { continue; }
            let _positions = memory.reserve(batch.len().checked_mul(32).ok_or_else(|| invalid("Event positions exceed memory"))?)?;
            let positions = batch.headers().iter().map(|header| {
                let event = header.position.map(|position| (position.transaction.0, position.ordinal));
                let (transaction, ordinal) = shift_metadata_position(event, original.0, shift)
                    .ok_or_else(|| invalid("Prepared event has another original order or exhausted its ordinal"))?;
                Ok(EventPosition { transaction: rtdb_value::position::TxId(transaction), ordinal })
            }).collect::<Result<Vec<_>>>()?;
            let rebound = rtdb_format::batch::append_event_positions(batch.funded(), positions, memory)?;
            write.batch = Some(IndexBatch::from_funded(rebound, memory)?);
        }
        Ok(())
    }

    pub fn assign_event_origins(mut self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        self.segments.take();
        let commit = rtdb_value::time::EventOrigin::new_commit();
        // An origin's source coordinate is the batch's position now that the live index has no block numbering.
        let block = Version(u64::try_from(self.tx_key.tx_id.0).map_err(|_| invalid("A transaction precedes the log"))?);
        let mut first = 0u64;
        for table in self.tables.values_mut() {
            let Some(batch) = &table.batch else { continue; };
            if batch.is_empty() { continue; }
            let last = first.checked_add(batch.len() as u64).ok_or_else(|| invalid("Event ordinal overflow"))?;
            if !batch.view().has_origin_column() {
                let origins = (first..last).map(|ordinal| Some(rtdb_value::time::EventOrigin::at(commit, ordinal, block)));
                let resolved = rtdb_format::batch::append_origins(batch.funded(), origins, memory)?;
                let resolved = IndexBatch::from_funded_rows_of(resolved, std::iter::once(batch.as_ref()), memory)?;
                table.batch = Some(resolved);
            }
            first = last;
        }
        Ok(self)
    }
}
