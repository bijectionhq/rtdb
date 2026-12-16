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

    /// Only a single-table application batch (all puts or all deletes) and its receipt have a bounded order patch.
    /// The caller checks the request, table definition and transaction sections.
    pub fn can_rebind_order(&self, table: &TableRef) -> bool {
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        if self.tables.len() != 2 || *table == receipts || !self.labels.is_empty() || !self.renewed.is_empty()
            || !self.index_changes.is_empty() || !self.index.is_empty() || !self.automatic_expiries.is_empty()
        {
            return false;
        }
        let (Some(user), Some(ledger)) = (self.tables.get(table), self.tables.get(&receipts)) else { return false };
        let (Some(user_batch), Some(receipt_batch)) = (user.batch(), ledger.batch()) else { return false };
        let user_headers = user_batch.headers();
        let Some(first) = user_headers.first() else { return false };
        let [receipt_header] = receipt_batch.headers() else { return false };
        let user_op = first.op;
        if user_op != EventOp::Put && user_op != EventOp::Delete {
            return false;
        }
        user.placement.is_home() && user.declared_columns.is_empty() && !user_batch.view().has_origin_column()
            && user_headers.iter().enumerate().all(|(ordinal, header)| {
                header.op == user_op
                    && header.position == Some(EventPosition { transaction: self.tx_key.tx_id, ordinal: ordinal as u64 })
            })
            && ledger.placement.is_home() && ledger.declared_columns.is_empty() && !receipt_batch.view().has_origin_column()
            && receipt_header.op == EventOp::Put
            && receipt_header.position == Some(EventPosition {
                transaction: self.tx_key.tx_id,
                ordinal: user_headers.len() as u64,
            })
    }

    /// Rebind order headers and basis/receipt cells in place, sharing every unchanged Arrow payload buffer.
    #[allow(clippy::too_many_arguments)]
    pub fn rebind_order(
        mut self, table: &TableRef, tx_key: TransactionKey, predecessor: Option<TransactionKey>,
        valid_times: Option<&[Interval]>, receipt_encoded: &[u8], basis_bytes: Option<&[u8]>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        if !self.can_rebind_order(table) { return Ok(None); }
        let Some(row) = self.tables.get_mut(table) else { return Ok(None) };
        let Some(batch) = row.batch() else { return Ok(None) };
        let row_count = batch.len();
        if valid_times.is_some_and(|valids| valids.len() != row_count) { return Ok(None); }
        let mut headers = batch.headers().to_vec();
        let op_kind = headers[0].op;
        for (ordinal, header) in headers.iter_mut().enumerate() {
            header.system_from = tx_key.system_time;
            header.position = Some(EventPosition { transaction: tx_key.tx_id, ordinal: ordinal as u64 });
            if let Some(valids) = valid_times {
                header.valid_time = valids[ordinal];
            }
        }
        let schema = Arc::clone(batch.funded().schema());
        let mut columns = batch.funded().columns().to_vec();
        let pos_idx = schema.index_of(rtdb_format::event::EVENT_POSITION_FIELD).map_err(invalid)?;
        let sys_idx = schema.index_of("_system_from").map_err(invalid)?;
        let vf_idx = if valid_times.is_some() { Some(schema.index_of("_valid_from").map_err(invalid)?) } else { None };
        let vt_idx = if valid_times.is_some() { Some(schema.index_of("_valid_to").map_err(invalid)?) } else { None };
        let op_idx = if op_kind == EventOp::Put { Some(schema.index_of("op").map_err(invalid)?) } else { None };

        let mut slab = RebindSlab::new(row_count.saturating_mul(96).saturating_add(64));
        let pos_slice = slab.push_positions((0..row_count).map(|ordinal| EventPosition {
            transaction: tx_key.tx_id, ordinal: ordinal as u64,
        }));
        let sys_slice = slab.push_i64_uniform(row_count, tx_key.system_time.0);
        let valid_slices = valid_times.map(|valids| {
            let vf = slab.push_i64s(valids.iter().map(|valid| valid.lower().0));
            let vt = slab.push_i64s(valids.iter().map(|valid| valid.upper().0));
            (vf, vt)
        });
        let basis_plan = if op_kind == EventOp::Put {
            let Some(basis_bytes) = basis_bytes else { return Ok(None) };
            let name = rtdb_format::SystemColumn::WrittenBasis.name();
            let Some(ty) = batch.put_types().get(name) else { return Ok(None) };
            if *ty == LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary) {
                Some(BasisPlan::Slab(slab.push_binary_uniform(row_count, basis_bytes)?))
            } else {
                Some(BasisPlan::Generic(ty, basis_bytes))
            }
        } else {
            if basis_bytes.is_some() { return Ok(None); }
            None
        };
        let (slab_buf, slab_owner) = slab.freeze(memory)?;
        columns[pos_idx] = slice_positions(&slab_buf, pos_slice, slab_owner.clone())?;
        columns[sys_idx] = slice_timestamps(&slab_buf, sys_slice, row_count, slab_owner.clone());
        if let (Some(vf_i), Some(vt_i), Some((vf_s, vt_s))) = (vf_idx, vt_idx, valid_slices) {
            columns[vf_i] = slice_timestamps(&slab_buf, vf_s, row_count, slab_owner.clone());
            columns[vt_i] = slice_timestamps(&slab_buf, vt_s, row_count, slab_owner.clone());
        }
        if let (Some(op), Some(plan)) = (op_idx, basis_plan) {
            let Some(patched_op) = patch_put_written_basis_slab(
                &columns[op], plan, row_count, &slab_buf, slab_owner.clone(), memory,
            )? else { return Ok(None) };
            columns[op] = patched_op;
        }
        let funded = FundedBatch::from_columns(schema, columns, row_count)?;
        row.batch = Some(IndexBatch::from_rebound(batch, funded, headers, memory)?);

        // Patch only the receipt's order headers and encoded receipt body; _id, key and namespace stay shared.
        if !patch_receipt_table(&mut self.tables, tx_key, row_count as u64, receipt_encoded, memory)? {
            return Ok(None);
        }
        // Construction also discards any segments cached under the provisional order.
        Self::new(tx_key, predecessor, self.tables).map(Some)
    }

    /// Rebind a multi-table typed adapter batch, its `$places`/`$changes`/`$units` index tables, its receipt,
    /// and its derived `IndexDelta` entries in place, sharing every unchanged Arrow payload buffer.
    #[allow(clippy::too_many_arguments)]
    pub fn rebind_adapter_order(
        mut self,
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
        use arrow_array::{BinaryArray, FixedSizeBinaryArray};
        use rtdb_fold_core::temporal::time_map::receipts_table;

        let receipts = receipts_table();
        let expected_tables = data_tables.len() + index_tables.len() + changes_tables.len();
        if !self.renewed.is_empty() || !self.index_changes.is_empty() || !self.automatic_expiries.is_empty()
            || self.tables.len() != expected_tables + 1 || !self.tables.contains_key(&receipts)
        {
            return Ok(None);
        }
        let Ok(new_position) = u64::try_from(tx_key.tx_id.0) else { return Ok(None) };
        let from_commit = Interval::new(tx_key.system_time, Timestamp::MAX)?;
        let old_pos_bytes = old_position.to_be_bytes();
        let new_pos_bytes = new_position.to_be_bytes();
        let old_tx_id = self.tx_key.tx_id;

        let tables = data_tables.iter().map(|t| (t, TableRebind::Data))
            .chain(index_tables.iter().map(|t| (t, TableRebind::Index)))
            .chain(changes_tables.iter().map(|(t, pos_offsets)| (*t, TableRebind::Changes { pos_offsets })));
        for (table, rebind) in tables {
            if *table == receipts { return Ok(None); }
            let Some(row) = self.tables.get_mut(table) else { return Ok(None) };
            let Some(batch) = row.batch() else { return Ok(None) };
            if !row.placement.is_home() || !row.declared_columns.is_empty()
                || batch.is_empty() || batch.view().has_origin_column()
            {
                return Ok(None);
            }
            let row_count = batch.len();
            let mut headers = batch.headers().to_vec();
            let mut slab = RebindSlab::new(row_count.saturating_mul(128).saturating_add(64));
            let pos_offset_start = {
                slab.align8();
                let start = slab.bytes.len();
                for header in &mut headers {
                    let Some(pos) = header.position else { return Ok(None) };
                    if pos.transaction != old_tx_id { return Ok(None); }
                    let next = EventPosition { transaction: tx_key.tx_id, ordinal: pos.ordinal };
                    header.position = Some(next);
                    header.system_from = tx_key.system_time;
                    slab.bytes.extend_from_slice(&next.to_bytes());
                }
                (start, slab.bytes.len() - start)
            };
            let sys_slice = slab.push_i64_uniform(row_count, tx_key.system_time.0);
            let schema = Arc::clone(batch.funded().schema());
            let mut columns = batch.funded().columns().to_vec();
            let pos_idx = schema.index_of(rtdb_format::event::EVENT_POSITION_FIELD).map_err(invalid)?;
            let sys_idx = schema.index_of("_system_from").map_err(invalid)?;

            match rebind {
                TableRebind::Data => {
                    if headers.iter().any(|h| h.op != EventOp::Put && h.op != EventOp::Delete) {
                        return Ok(None);
                    }
                    let put_count = headers.iter().filter(|h| h.op == EventOp::Put).count();
                    let basis_plan = if put_count > 0 {
                        let name = rtdb_format::SystemColumn::WrittenBasis.name();
                        let Some(ty) = batch.put_types().get(name) else { return Ok(None) };
                        if *ty == LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary) {
                            Some(BasisPlan::Slab(slab.push_binary_uniform(put_count, basis_bytes)?))
                        } else {
                            Some(BasisPlan::Generic(ty, basis_bytes))
                        }
                    } else {
                        None
                    };
                    let (slab_buf, slab_owner) = slab.freeze(memory)?;
                    columns[pos_idx] = slice_positions(&slab_buf, pos_offset_start, slab_owner.clone())?;
                    columns[sys_idx] = slice_timestamps(&slab_buf, sys_slice, row_count, slab_owner.clone());
                    if let Some(plan) = basis_plan {
                        let op = schema.index_of("op").map_err(invalid)?;
                        let Some(patched_op) = patch_put_written_basis_slab(
                            &columns[op], plan, put_count, &slab_buf, slab_owner.clone(), memory,
                        )? else { return Ok(None) };
                        columns[op] = patched_op;
                    }
                }
                TableRebind::Index => {
                    if headers.iter().any(|h| h.op != EventOp::Put) { return Ok(None); }
                    for header in &mut headers { header.valid_time = from_commit; }
                    let name = rtdb_format::SystemColumn::WrittenBasis.name();
                    let Some(ty) = batch.put_types().get(name) else { return Ok(None) };
                    let basis_plan = if *ty == LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary) {
                        BasisPlan::Slab(slab.push_binary_uniform(row_count, basis_bytes)?)
                    } else {
                        BasisPlan::Generic(ty, basis_bytes)
                    };
                    let (slab_buf, slab_owner) = slab.freeze(memory)?;
                    columns[pos_idx] = slice_positions(&slab_buf, pos_offset_start, slab_owner.clone())?;
                    let sys_col = slice_timestamps(&slab_buf, sys_slice, row_count, slab_owner.clone());
                    columns[sys_idx] = sys_col.clone();
                    columns[schema.index_of("_valid_from").map_err(invalid)?] = sys_col;
                    let op = schema.index_of("op").map_err(invalid)?;
                    let Some(patched_op) = patch_put_written_basis_slab(
                        &columns[op], basis_plan, row_count, &slab_buf, slab_owner.clone(), memory,
                    )? else { return Ok(None) };
                    columns[op] = patched_op;
                }
                TableRebind::Changes { pos_offsets } => {
                    if pos_offsets.len() != row_count || headers.iter().any(|h| h.op != EventOp::Put) {
                        return Ok(None);
                    }
                    for header in &mut headers { header.valid_time = from_commit; }
                    let op = schema.index_of("op").map_err(invalid)?;
                    let (id_slot, basis_slot, iid_slice, id_slices, basis_plan) = {
                        let original_op = &columns[op];
                        let Some(union) = original_op.array().as_any().downcast_ref::<UnionArray>() else { return Ok(None) };
                        let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(None) };
                        let Some((_, (tag, _))) = fields.iter().enumerate().find(|(_, (_, field))| field.name() == "put")
                            else { return Ok(None) };
                        let Some(put) = union.child(tag).as_any().downcast_ref::<StructArray>() else { return Ok(None) };
                        if put.len() != row_count { return Ok(None) };
                        let Some(id_slot) = put.fields().iter().position(|field| field.name() == "_id") else { return Ok(None) };
                        let Some(id_array) = put.columns()[id_slot].as_any().downcast_ref::<BinaryArray>() else { return Ok(None) };
                        let basis_name = rtdb_format::SystemColumn::WrittenBasis.name();
                        let Some(basis_slot) = put.fields().iter().position(|field| field.name() == basis_name) else { return Ok(None) };
                        let Some(basis_ty) = batch.put_types().get(basis_name) else { return Ok(None) };
                        let table_iids = lineage_keys.table(table);
                        let mut updated_ids = Vec::with_capacity(row_count);
                        slab.align8();
                        let iid_start = slab.bytes.len();
                        for (row_idx, (header, &pos_offset)) in headers.iter_mut().zip(pos_offsets).enumerate() {
                            let old_id = id_array.value(row_idx);
                            if pos_offset.checked_add(8).is_none_or(|end| end > old_id.len())
                                || &old_id[pos_offset..pos_offset + 8] != old_pos_bytes.as_slice()
                            {
                                return Ok(None);
                            }
                            let mut updated = old_id.to_vec();
                            updated[pos_offset..pos_offset + 8].copy_from_slice(&new_pos_bytes);
                            let new_iid = table_iids.of(&EntityId::Binary(updated.clone()));
                            header.iid = new_iid;
                            slab.bytes.extend_from_slice(&new_iid.0);
                            updated_ids.push(updated);
                        }
                        let iid_slice = (iid_start, slab.bytes.len() - iid_start);
                        let id_slices = slab.push_binaries(&updated_ids)?;
                        let basis_plan = if *basis_ty == LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary) {
                            BasisPlan::Slab(slab.push_binary_uniform(row_count, basis_bytes)?)
                        } else {
                            BasisPlan::Generic(basis_ty, basis_bytes)
                        };
                        (id_slot, basis_slot, iid_slice, id_slices, basis_plan)
                    };
                    let (slab_buf, slab_owner) = slab.freeze(memory)?;
                    columns[pos_idx] = slice_positions(&slab_buf, pos_offset_start, slab_owner.clone())?;
                    let sys_col = slice_timestamps(&slab_buf, sys_slice, row_count, slab_owner.clone());
                    columns[sys_idx] = sys_col.clone();
                    columns[schema.index_of("_valid_from").map_err(invalid)?] = sys_col;
                    let iid_array = FixedSizeBinaryArray::try_new(
                        16,
                        slab_buf.slice_with_length(iid_slice.0, iid_slice.1),
                        None,
                    ).map_err(invalid)?;
                    columns[schema.index_of("_iid").map_err(invalid)?] =
                        FundedColumn::from_funded_copies(Arc::new(iid_array), slab_owner.clone());
                    let id_col_array = slice_binary(&slab_buf, id_slices, row_count)?;
                    let (basis_col_array, extra_owner) = match basis_plan {
                        BasisPlan::Slab(slices) => (slice_binary(&slab_buf, slices, row_count)?, slab_owner.clone()),
                        BasisPlan::Generic(ty, bytes) => {
                            let value = Value::Binary(bytes.to_vec());
                            let refs = vec![&value; row_count];
                            let col = rtdb_columnar::copy_funded_column_refs(ty, &refs, memory)?;
                            let mut combined_op = columns[op].with_replaced_array(Arc::clone(columns[op].array()), slab_owner.clone());
                            for owner in col.owners() {
                                combined_op = combined_op.with_replaced_array(Arc::clone(combined_op.array()), Some(Arc::clone(owner)));
                            }
                            let Some(patched) = patch_put_struct_column(
                                &combined_op,
                                &[(id_slot, id_col_array), (basis_slot, Arc::clone(col.array()))],
                                None,
                            )? else { return Ok(None) };
                            columns[op] = patched;
                            let funded = FundedBatch::from_columns(schema, columns, row_count)?;
                            row.batch = Some(IndexBatch::from_rebound(batch, funded, headers, memory)?);
                            continue;
                        }
                    };
                    let Some(patched_op) = patch_put_struct_column(
                        &columns[op],
                        &[(id_slot, id_col_array), (basis_slot, basis_col_array)],
                        extra_owner,
                    )? else { return Ok(None) };
                    columns[op] = patched_op;
                }
            }
            let funded = FundedBatch::from_columns(schema, columns, row_count)?;
            row.batch = Some(IndexBatch::from_rebound(batch, funded, headers, memory)?);
        }

        // Preserve the receipt's existing within-commit ordinal while rebinding transaction id, time, and body.
        let receipt_ordinal = {
            let Some(ledger) = self.tables.get(&receipts) else { return Ok(None) };
            let Some(batch) = ledger.batch() else { return Ok(None) };
            let [header] = batch.headers() else { return Ok(None) };
            if !ledger.placement.is_home() || !ledger.declared_columns.is_empty()
                || batch.view().has_origin_column() || header.op != EventOp::Put
            {
                return Ok(None);
            }
            let Some(pos) = header.position else { return Ok(None) };
            if pos.transaction != old_tx_id { return Ok(None); }
            pos.ordinal
        };
        if !patch_receipt_table(&mut self.tables, tx_key, receipt_ordinal, receipt_encoded, memory)? {
            return Ok(None);
        }

        // Patch derived IndexDelta entries (occupancy + non-temporal ordered/total sections) in place.
        let old_time = old_system_time.0;
        let new_time = tx_key.system_time.0;
        for (section_key, entries) in &mut self.index {
            let sliced = sliced_sections.contains(section_key);
            for entry in entries {
                if entry.at != old_position || entry.time != old_time {
                    return Ok(None);
                }
                entry.at = new_position;
                entry.time = new_time;
                if entry.version.version == old_position {
                    if entry.version.system_from != old_time {
                        return Ok(None);
                    }
                    if sliced {
                        let Some(ver_start) = entry.key.len().checked_sub(VersionId::ENCODED + 16) else { return Ok(None) };
                        let mut old_ver = Vec::with_capacity(VersionId::ENCODED);
                        entry.version.encode(&mut old_ver);
                        if &entry.key[ver_start..ver_start + VersionId::ENCODED] != old_ver.as_slice() {
                            return Ok(None);
                        }
                        entry.version.version = new_position;
                        entry.version.system_from = new_time;
                        let mut new_ver = Vec::with_capacity(VersionId::ENCODED);
                        entry.version.encode(&mut new_ver);
                        entry.key[ver_start..ver_start + VersionId::ENCODED].copy_from_slice(&new_ver);
                    } else {
                        entry.version.version = new_position;
                        entry.version.system_from = new_time;
                    }
                }
            }
        }

        let labels = self.labels;
        let index = self.index;
        Self::new(tx_key, predecessor, self.tables).map(|write| Some(write.with_labels(labels).with_index(index)))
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

type BinarySlices = ((usize, usize), (usize, usize));

enum BasisPlan<'a> {
    Slab(BinarySlices),
    Generic(&'a LogicalType, &'a [u8]),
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
        let rem = self.bytes.len() & 7;
        if rem != 0 {
            self.bytes.resize(self.bytes.len() + (8 - rem), 0);
        }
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

    fn push_positions(&mut self, positions: impl Iterator<Item = EventPosition>) -> (usize, usize) {
        self.align8();
        let offset = self.bytes.len();
        for position in positions {
            self.bytes.extend_from_slice(&position.to_bytes());
        }
        (offset, self.bytes.len() - offset)
    }

    fn push_binary_uniform(&mut self, count: usize, value: &[u8]) -> Result<BinarySlices> {
        let step = i32::try_from(value.len()).map_err(|_| invalid("Patched binary cell exceeds i32 length"))?;
        self.align8();
        let off_start = self.bytes.len();
        let mut cursor = 0i32;
        self.bytes.extend_from_slice(&cursor.to_ne_bytes());
        for _ in 0..count {
            cursor = cursor.checked_add(step).ok_or_else(|| invalid("Patched binary column exceeds i32 offsets"))?;
            self.bytes.extend_from_slice(&cursor.to_ne_bytes());
        }
        let off_len = self.bytes.len() - off_start;
        self.align8();
        let val_start = self.bytes.len();
        for _ in 0..count {
            self.bytes.extend_from_slice(value);
        }
        let val_len = self.bytes.len() - val_start;
        Ok(((off_start, off_len), (val_start, val_len)))
    }

    fn push_binaries(&mut self, values: &[Vec<u8>]) -> Result<BinarySlices> {
        self.align8();
        let off_start = self.bytes.len();
        let mut cursor = 0i32;
        self.bytes.extend_from_slice(&cursor.to_ne_bytes());
        for value in values {
            let step = i32::try_from(value.len()).map_err(|_| invalid("Patched binary cell exceeds i32 length"))?;
            cursor = cursor.checked_add(step).ok_or_else(|| invalid("Patched binary column exceeds i32 offsets"))?;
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
        let num_blocks = byte_len.div_ceil(64);
        let credit = Credit::with_chunk(memory, 0);
        let mut blocks = try_funded_vec_with_capacity::<AlignedBlock64>(num_blocks, credit.allocator())?;
        for chunk in self.bytes.chunks(64) {
            let mut block = AlignedBlock64([0u8; 64]);
            block.0[..chunk.len()].copy_from_slice(chunk);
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

fn patch_put_struct_column(
    original_op: &FundedColumn,
    replacements: &[(usize, ArrayRef)],
    slab_owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
) -> Result<Option<FundedColumn>> {
    let Some(union) = original_op.array().as_any().downcast_ref::<UnionArray>() else { return Ok(None) };
    let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(None) };
    let Some((index, (tag, _))) = fields.iter().enumerate().find(|(_, (_, field))| field.name() == "put")
        else { return Ok(None) };
    let Some(put) = union.child(tag).as_any().downcast_ref::<StructArray>() else { return Ok(None) };
    let mut put_arrays = put.columns().to_vec();
    for (slot, replacement) in replacements {
        put_arrays[*slot] = Arc::clone(replacement);
    }
    let mut new_put: Option<ArrayRef> = Some(Arc::new(
        StructArray::try_new(put.fields().clone(), put_arrays, put.nulls().cloned()).map_err(invalid)?,
    ));
    let mut children = Vec::with_capacity(fields.len());
    for (i, (id, _)) in fields.iter().enumerate() {
        if i == index {
            children.push(new_put.take().expect("put leg appears once"));
        } else {
            children.push(Arc::clone(union.child(id)));
        }
    }
    let new_union = UnionArray::try_new(
        fields.clone(),
        union.type_ids().clone(),
        union.offsets().cloned(),
        children,
    ).map_err(invalid)?;
    Ok(Some(original_op.with_replaced_array(Arc::new(new_union), slab_owner)))
}

fn patch_put_written_basis_slab(
    original_op: &FundedColumn,
    plan: BasisPlan<'_>,
    put_count: usize,
    slab: &arrow_buffer::Buffer,
    slab_owner: Option<Arc<rtdb_columnar::FundedAllocation>>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedColumn>> {
    let Some(union) = original_op.array().as_any().downcast_ref::<UnionArray>() else { return Ok(None) };
    let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(None) };
    let Some((_, (tag, _))) = fields.iter().enumerate().find(|(_, (_, field))| field.name() == "put")
        else { return Ok(None) };
    let Some(put) = union.child(tag).as_any().downcast_ref::<StructArray>() else { return Ok(None) };
    if put.len() != put_count { return Ok(None); }
    let name = rtdb_format::SystemColumn::WrittenBasis.name();
    let Some(slot) = put.fields().iter().position(|field| field.name() == name) else { return Ok(None) };
    match plan {
        BasisPlan::Slab(slices) => {
            let basis_array = slice_binary(slab, slices, put_count)?;
            patch_put_struct_column(original_op, &[(slot, basis_array)], slab_owner)
        }
        BasisPlan::Generic(ty, bytes) => {
            let value = Value::Binary(bytes.to_vec());
            let refs = vec![&value; put.len()];
            let col = rtdb_columnar::copy_funded_column_refs(ty, &refs, memory)?;
            let mut base = original_op.clone();
            for owner in col.owners() {
                base = base.with_replaced_array(Arc::clone(base.array()), Some(Arc::clone(owner)));
            }
            patch_put_struct_column(&base, &[(slot, Arc::clone(col.array()))], None)
        }
    }
}

fn patch_receipt_table(
    tables: &mut BTreeMap<TableRef, TableWrite>,
    tx_key: TransactionKey,
    ordinal: u64,
    receipt_encoded: &[u8],
    memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, receipts_table};

    let Some(ledger) = tables.get_mut(&receipts_table()) else { return Ok(false) };
    let Some(original) = ledger.batch() else { return Ok(false) };
    let mut receipt_header = original.header(0)?;
    let receipt_position = EventPosition { transaction: tx_key.tx_id, ordinal };
    receipt_header.system_from = tx_key.system_time;
    receipt_header.position = Some(receipt_position);
    let receipt_schema = Arc::clone(original.funded().schema());
    let mut receipt_columns = original.funded().columns().to_vec();
    let receipt_op = receipt_schema.index_of("op").map_err(invalid)?;
    let original_op = &receipt_columns[receipt_op];
    let Some(union) = original_op.array().as_any().downcast_ref::<UnionArray>() else { return Ok(false) };
    let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return Ok(false) };
    let Some((_, (tag, _))) = fields.iter().enumerate().find(|(_, (_, field))| field.name() == "put")
        else { return Ok(false) };
    let Some(put) = union.child(tag).as_any().downcast_ref::<StructArray>() else { return Ok(false) };
    let Some(slot) = put.fields().iter().position(|field| field.name() == RECEIPT_BODY) else { return Ok(false) };

    let mut slab = RebindSlab::new(receipt_encoded.len().saturating_add(64));
    let pos_slice = slab.push_positions(std::iter::once(receipt_position));
    let sys_slice = slab.push_i64_uniform(1, tx_key.system_time.0);
    let body_slices = slab.push_binary_uniform(1, receipt_encoded)?;
    let (slab_buf, slab_owner) = slab.freeze(memory)?;

    let body_array = slice_binary(&slab_buf, body_slices, 1)?;
    let Some(new_receipt_op) = patch_put_struct_column(original_op, &[(slot, body_array)], slab_owner.clone())? else {
        return Ok(false);
    };
    receipt_columns[receipt_schema.index_of(rtdb_format::event::EVENT_POSITION_FIELD).map_err(invalid)?] =
        slice_positions(&slab_buf, pos_slice, slab_owner.clone())?;
    receipt_columns[receipt_schema.index_of("_system_from").map_err(invalid)?] =
        slice_timestamps(&slab_buf, sys_slice, 1, slab_owner);
    receipt_columns[receipt_op] = new_receipt_op;
    let receipt_funded = FundedBatch::from_columns(receipt_schema, receipt_columns, 1)?;
    ledger.batch = Some(IndexBatch::from_rebound(original, receipt_funded, vec![receipt_header], memory)?);
    Ok(true)
}
