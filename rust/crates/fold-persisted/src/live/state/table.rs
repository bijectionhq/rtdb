use super::*;

#[derive(Clone, Debug)]
pub struct LiveTable {
    pub(super) table: TableRef,
    pub(super) relation: LiveRelation,
    pub(super) row_count: u32,
    pub(super) lineage: LiveRowLineage,
    pub(super) column_types: Arc<StructFields<LogicalType>>,
    pub(super) declared_columns: Arc<StructFields<LogicalType>>,
    pub(super) trie: MemoryHashTrie,
    pub(super) binary_keys: Option<BinaryKeys>,
    pub(super) last_system_time: Option<Timestamp>,
    pub(super) located: LocatedLeaves,
}

/// Ordered nominations of binary entity identities held by a live table.
/// The immutable directory shares its prefix between versions of the live relation.
#[derive(Clone, Debug, Default)]
pub(super) struct BinaryKeys {
    pub(super) entries: imbl::OrdMap<(Arc<[u8]>, Iid), ()>,
    pub(super) reservations: imbl::Vector<Arc<MemoryReservation>>,
    pub(super) bytes: u64,
}

impl BinaryKeys {
    pub(super) fn for_table(table: &TableRef) -> Option<Self> {
        let name = table.table.strip_suffix("$units").unwrap_or(&table.table);
        (rtdb_typed::model::typed_table(&table.schema, name)
            || *table == rtdb_fold_core::temporal::time_map::receipts_table()).then(Self::default)
    }

    pub(super) fn append(&mut self, batch: &IndexBatch) -> Result<bool> {
        self.append_batches(std::slice::from_ref(&batch))
    }

    pub(super) fn append_batches(&mut self, batches: &[&IndexBatch]) -> Result<bool> {
        for run in batches.chunk_by(|a, b| {
            Arc::ptr_eq(a.arrow_reservation().budget(), b.arrow_reservation().budget())
        }) {
            if !self.append_in_budget(run)? { return Ok(false); }
        }
        Ok(true)
    }

    fn append_in_budget(&mut self, batches: &[&IndexBatch]) -> Result<bool> {
        use arrow_array::BinaryArray;

        let Some(first) = batches.first() else { return Ok(true); };
        let memory = first.arrow_reservation().budget();
        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        let mut pending_keys: Vec<(Arc<[u8]>, Iid)> = Vec::with_capacity(total_rows);
        for &batch in batches {
            let headers = batch.headers();
            // Fast path: directly index the put struct's BinaryArray `_id` column once per batch.
            let fast = batch.arrow().column_by_name("op")
                .and_then(|col| col.as_any().downcast_ref::<UnionArray>())
                .and_then(|union| {
                    let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return None };
                    let (tag, _) = fields.iter().find(|(_, field)| field.name() == "put")?;
                    let put = union.child(tag).as_any().downcast_ref::<StructArray>()?;
                    let slot = put.fields().iter().position(|field| field.name() == "_id")?;
                    let ids = put.column(slot).as_any().downcast_ref::<BinaryArray>()?;
                    Some((union, tag, ids))
                });
            if let Some((union, put_tag, ids)) = fast {
                for (row, header) in headers.iter().enumerate() {
                    if header.op != EventOp::Put || union.type_id(row) != put_tag { continue; }
                    let offset = union.value_offset(row);
                    if ids.is_null(offset) { return Ok(false); }
                    let bytes = ids.value(offset);
                    pending_keys.push((Arc::<[u8]>::from(bytes), header.iid));
                }
                continue;
            }
            for (row, header) in headers.iter().enumerate() {
                if header.op != EventOp::Put { continue; }
                let event = batch.view().borrow_event(row)?;
                let Some((field, array, offset)) = event.put_column("_id") else { continue; };
                let id = rtdb_columnar::ColumnReader::new(field)?.read_owned_entity_id(array, offset)?;
                let Some(rtdb_columnar::EntityIdRef::Binary(bytes)) = id else { return Ok(false); };
                pending_keys.push((Arc::<[u8]>::from(bytes), header.iid));
            }
        }
        if !pending_keys.is_empty() {
            if self.entries.is_empty() && pending_keys.len() > 1 {
                pending_keys.sort_unstable();
            }
            let mut deduped_bytes = 0usize;
            let mut inserted = false;
            for key in pending_keys {
                let key_len = key.0.len();
                if self.entries.insert(key, ()).is_none() {
                    deduped_bytes = deduped_bytes.saturating_add(key_len.saturating_add(128));
                    inserted = true;
                }
            }
            if inserted {
                let reserved = memory.reserve(deduped_bytes)?;
                self.bytes = self.bytes.saturating_add(reserved.bytes() as u64);
                self.reservations.push_back(reserved);
            }
        }
        Ok(true)
    }

    pub(super) fn range<'a>(&'a self, lo: &[u8], hi: &[u8]) -> impl DoubleEndedIterator<Item = (&'a [u8], Iid)> + use<'a> {
        let lower = Included((Arc::<[u8]>::from(lo), Iid::MIN));
        let upper = if hi.is_empty() { Unbounded } else { Excluded((Arc::<[u8]>::from(hi), Iid::MIN)) };
        self.entries.range((lower, upper)).map(|((key, iid), _)| (key.as_ref(), *iid))
    }
}

/// A trie leaf's rows in iid order, each located in its table's relation with its header copied out.
#[derive(Debug)]
pub struct LocatedRows { pub located: Vec<(u32, u32)>, pub headers: Vec<EventHeader>, pub(super) _reservation: Option<Arc<MemoryReservation>> }

/// The leaves a snapshot's scans have located, keyed by the leaf's address in the snapshot's own trie.
/// A clone starts empty so each snapshot releases its own located-row reservations when dropped.
#[derive(Debug, Default)]
pub(super) struct LocatedLeaves(pub(super) std::sync::Mutex<std::collections::HashMap<usize, Arc<LocatedRows>>>);
impl Clone for LocatedLeaves { fn clone(&self) -> Self { Self::default() } }

impl LiveTable {
    pub fn new(table: TableRef, config: TrieConfig) -> Self {
        let binary_keys = BinaryKeys::for_table(&table);
        Self { table, relation: LiveRelation::default(), row_count: 0, lineage: LiveRowLineage::empty(), column_types: Arc::default(), declared_columns: Arc::default(), trie: MemoryHashTrie::new(config), binary_keys, last_system_time: None, located: LocatedLeaves::default() }
    }
    pub fn relation(&self) -> &LiveRelation { &self.relation }

    pub fn table(&self) -> &TableRef { &self.table }
    pub fn row_count(&self) -> u32 { self.row_count }
    pub fn column_types(&self) -> &StructFields<LogicalType> { &self.column_types }
    pub fn declared_columns(&self) -> &StructFields<LogicalType> { &self.declared_columns }
    pub fn trie(&self) -> &MemoryHashTrie { &self.trie }

    pub(crate) fn has_binary_keys(&self) -> bool { self.binary_keys.is_some() }

    pub(crate) fn binary_ids<'a>(&'a self, lo: &[u8], hi: &[u8]) -> impl DoubleEndedIterator<Item = (&'a [u8], Iid)> + use<'a> {
        let keys = self.binary_keys.as_ref().map(|keys| keys.range(lo, hi));
        keys.into_iter().flatten()
    }
    pub fn has_canonical_entity_iids(&self, iids: &TableIids) -> bool {
        self.batches().all(|batch| batch.has_canonical_iids(iids).unwrap_or(false))
    }
    pub fn batches(&self) -> impl Iterator<Item = &Arc<IndexBatch>> { self.relation.iter().map(|(_, batch)| batch) }
    pub fn row_lineage(&self) -> &LiveRowLineage { &self.lineage }

    /// The unconsumed batches and the prefix to skip in the first one.
    /// A live table's growing relation preserves row addresses across appends.
    pub fn batches_from(&self, row: u32) -> impl Iterator<Item = (&Arc<IndexBatch>, usize)> {
        self.relation.from_row(row).map(move |(start, batch)| (batch, row.saturating_sub(*start) as usize))
    }
    pub(super) fn locate_row(&self, row: u32) -> Result<(usize, u32)> {
        if row >= self.row_count { return Err(invalid("Live table row exceeds its retained batches")); }
        self.relation.last_started(row)
            .ok_or_else(|| invalid("Live table row has no owning batch"))
    }
    pub fn locate(&self, row: u32) -> Result<(u32, u32)> {
        let (index, offset) = self.locate_row(row)?;
        let index = u32::try_from(index).map_err(|_| invalid("Live table chunk exceeds u32 address space"))?;
        Ok((index, offset))
    }
    /// `leaf`'s rows located and their headers copied, once per snapshot; `leaf` is one of this table's trie leaves.
    pub fn located_rows(&self, leaf: &rtdb_format::trie::Leaf) -> Result<Arc<LocatedRows>> {
        let key = leaf as *const rtdb_format::trie::Leaf as usize;
        if let Some(rows) = self.cached_located_rows(leaf)? { return Ok(rows); }
        let rows = leaf.sorted_rows(self)?;
        let bytes = Self::located_row_bytes(rows.len())?;
        let reservation = self.shared_located_budget().map(|budget| budget.reserve(bytes)).transpose()?;
        let rows = self.copy_located_rows(&rows, reservation)?;
        Ok(Arc::clone(self.located.0.lock().map_err(|_| invalid("Located leaf cache is poisoned"))?.entry(key).or_insert(rows)))
    }

    pub(super) fn cached_located_rows(&self, leaf: &rtdb_format::trie::Leaf) -> Result<Option<Arc<LocatedRows>>> {
        let key = leaf as *const rtdb_format::trie::Leaf as usize;
        Ok(self.located.0.lock().map_err(|_| invalid("Located leaf cache is poisoned"))?.get(&key).cloned())
    }

    /// The budget that funds rows this table locates for its snapshot's readers: its data's own.
    pub(super) fn shared_located_budget(&self) -> Option<&Arc<MemoryBudget>> { self.relation.first().map(|(_, batch)| batch.arrow_reservation().budget()) }

    /// Locates the leaf under the caller's prepaid memory with no shared cache dependency.
    pub fn located_rows_in(&self, leaf: &rtdb_format::trie::Leaf, memory: &Arc<MemoryBudget>) -> Result<Arc<LocatedRows>> {
        let reservation = memory.reserve(Self::located_row_bytes(leaf.len())?)?;
        let (rows, _sorted) = leaf.sorted_rows_in(self, memory)?;
        self.copy_located_rows(&rows, Some(reservation))
    }

    /// The rows of `leaf` whose IID is one of `iids`, in the leaf's order, located with their headers copied.
    /// `leaf` is one of this table's trie leaves, and `memory` funds the copy; the leaf's other rows are neither sorted, located nor copied.
    pub fn located_rows_of(&self, leaf: &rtdb_format::trie::Leaf, iids: &std::collections::BTreeSet<Iid>, memory: &Arc<MemoryBudget>) -> Result<Arc<LocatedRows>> {
        self.locate_iid_rows(leaf, iids.iter().copied(), Some(memory))
    }

    /// `located_rows_of` for ascending, distinct `iids`, funded by `memory` where there is one.
    pub(super) fn locate_iid_rows(&self, leaf: &rtdb_format::trie::Leaf, iids: impl IntoIterator<Item = Iid>, memory: Option<&Arc<MemoryBudget>>) -> Result<Arc<LocatedRows>> {
        // A leaf orders its rows by IID, then newest row first; its sorted part already is, so only its short log needs reading in full.
        let data = leaf.data();
        let mut pending = leaf.pending().iter().map(|&row| Ok((self.iid(row)?, row))).collect::<Result<Vec<_>>>()?;
        pending.sort_unstable();
        let mut rows = Vec::new();
        for iid in iids {
            let (mut low, mut high) = (0, data.len());
            while low < high {
                let middle = low + (high - low) / 2;
                if self.iid(data[middle])? < iid { low = middle + 1; } else { high = middle; }
            }
            let first = rows.len();
            for &row in &data[low..] {
                if self.iid(row)? != iid { break; }
                rows.push(row);
            }
            let logged = pending.partition_point(|(logged, _)| *logged < iid);
            rows.extend(pending[logged..].iter().take_while(|(logged, _)| *logged == iid).map(|(_, row)| *row));
            rows[first..].sort_unstable_by(|left, right| right.cmp(left));
        }
        let reservation = memory.map(|memory| memory.reserve(Self::located_row_bytes(rows.len())?)).transpose()?;
        self.copy_located_rows(&rows, reservation)
    }

    pub(super) fn located_row_bytes(count: usize) -> Result<usize> {
        count.checked_mul(std::mem::size_of::<(u32, u32)>() + std::mem::size_of::<EventHeader>()).and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| invalid("Located leaf rows exceed addressable memory"))
    }

    pub(super) fn copy_located_rows(&self, rows: &[u32], _reservation: Option<Arc<MemoryReservation>>) -> Result<Arc<LocatedRows>> {
        let mut located = Vec::with_capacity(rows.len());
        let mut headers = Vec::with_capacity(rows.len());
        for row in rows.iter() {
            let at = self.locate(*row)?;
            headers.push(self.header_at(at)?);
            located.push(at);
        }
        Ok(Arc::new(LocatedRows { located, headers, _reservation }))
    }
    /// The header of a row `locate` found.
    pub fn header_at(&self, (chunk, offset): (u32, u32)) -> Result<EventHeader> {
        self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?.1.header(offset as usize)
    }
    /// The batch and position of the row `locate` found, without taking a handle on the batch.
    pub fn batch_at(&self, (chunk, offset): (u32, u32)) -> Result<(&Arc<IndexBatch>, u32)> {
        Ok((&self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?.1, offset))
    }
    /// The row `locate` found.
    pub fn row_at(&self, (chunk, offset): (u32, u32)) -> Result<RowSource> {
        let (_, batch) = self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?;
        Ok(RowSource { batch: Arc::clone(batch), row: offset as usize })
    }
    /// The header of `row`, without taking a handle on its batch.
    pub fn header(&self, row: u32) -> Result<EventHeader> {
        let (index, offset) = self.locate_row(row)?;
        self.chunk(index)?.header(offset as usize)
    }
    pub(super) fn chunk(&self, index: usize) -> Result<&Arc<IndexBatch>> {
        Ok(&self.relation.get(index).ok_or_else(|| invalid("Live table chunk is absent"))?.1)
    }
    pub fn row(&self, row: u32) -> Result<RowSource> {
        let (index, offset) = self.locate_row(row)?;
        Ok(RowSource { batch: Arc::clone(self.chunk(index)?), row: offset as usize })
    }

    fn locate_single_iid_rows(&self, leaf: &rtdb_format::trie::Leaf, iid: Iid, memory: Option<&Arc<MemoryBudget>>) -> Result<Option<Arc<LocatedRows>>> {
        let data = leaf.data();
        let (mut low, mut high) = (0, data.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if self.iid(data[middle])? < iid { low = middle + 1; } else { high = middle; }
        }
        let mut rows = Vec::new();
        for &row in &data[low..] {
            if self.iid(row)? != iid { break; }
            rows.push(row);
        }
        for &row in leaf.pending() {
            if self.iid(row)? == iid {
                rows.push(row);
            }
        }
        if rows.is_empty() {
            return Ok(None);
        }
        rows.sort_unstable_by(|left, right| right.cmp(left));
        let reservation = memory.map(|memory| memory.reserve(Self::located_row_bytes(rows.len())?)).transpose()?;
        self.copy_located_rows(&rows, reservation).map(Some)
    }

    pub fn iid_rows(&self, iid: Iid, prepaid: Option<&Arc<MemoryBudget>>) -> Result<(Option<Arc<LocatedRows>>, std::ops::Range<usize>)> {
        let mut node = self.trie.root().as_ref();
        let leaf = loop {
            match node {
                TrieNode::Leaf(leaf) => break Some(leaf),
                TrieNode::Branch { path, children } => {
                    let bucket = Bucketer::DEFAULT.bucket(iid, path.len())? as usize;
                    let Some(child) = &children[bucket] else { break None; };
                    node = child;
                }
            }
        };
        let rows = match leaf {
            None => None,
            Some(leaf) => match prepaid {
                Some(memory) => Some(self.located_rows_in(leaf, memory)?),
                // A snapshot that hasn't located the leaf yet, usually one a write just made, locates only this IID's rows.
                None => match self.cached_located_rows(leaf)? {
                    Some(rows) => Some(rows),
                    None => self.locate_single_iid_rows(leaf, iid, self.shared_located_budget())?,
                },
            },
        };
        let (first, end) = rows.as_ref().map_or((0, 0), |rows| {
            let first = rows.headers.partition_point(|header| header.iid < iid);
            let end = first + rows.headers[first..].partition_point(|header| header.iid == iid);
            (first, end)
        });
        Ok((rows, first..end))
    }

    /// Returns the stored headers for an IID in the live snapshot's history order.
    pub fn iid_headers(&self, iid: Iid) -> Result<impl Iterator<Item = EventHeader>> {
        let (rows, range) = self.iid_rows(iid, None)?;
        Ok(range.map(move |row| rows.as_ref().expect("nonempty history has a leaf").headers[row]))
    }

    pub fn iid_sources(&self, iid: Iid, memory: &Arc<MemoryBudget>) -> Result<impl Iterator<Item = Result<(EventHeader, RowSource)>>> {
        let (rows, range) = self.iid_rows(iid, memory.is_prepaid().then_some(memory))?;
        Ok(range.map(move |row| {
            let rows = rows.as_ref().expect("nonempty history has a leaf");
            Ok((rows.headers[row], self.row_at(rows.located[row])?))
        }))
    }

    pub fn row_of_version(&self, version: RowVersion) -> Result<Option<u32>> {
        let (rows, range) = self.iid_rows(version.iid, None)?;
        let Some(rows) = rows else { return Ok(None); };
        let mut matches = range.filter(|&row| rows.headers[row].version() == version);
        let Some(row) = matches.next() else { return Ok(None); };
        if matches.next().is_some() { return Ok(None); }
        let (chunk, offset) = rows.located[row];
        Ok(self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?.0.checked_add(offset))
    }
    pub fn append(&self, write: &TableWrite, system_time: Timestamp) -> Result<Self> {
        self.append_with_layout(write, system_time, false)
    }

    /// This table with every non-erase version `erased` hides replaced by a payload-free erase of the same iid at the
    /// same system time, rebuilt in append order; `None` when it holds none.
    /// An erase hides only versions at or below its own system time, all of which the ledger erase hides already, so
    /// the replacement changes no read; it keeps the table's rows non-empty, so its flush still covers the cut.
    /// Each erase event this table holds, as its iid and its mark: its system time and event ordinal.
    pub fn erases(&self) -> Result<Vec<(Iid, rtdb_fold_core::erasure::EraseMark)>> {
        let mut erases = Vec::new();
        for (_, batch) in self.relation.iter() {
            for row in 0..batch.len() {
                let header = batch.header(row)?;
                if header.op == EventOp::Erase {
                    erases.push((header.iid, rtdb_fold_core::erasure::EraseMark { time: header.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() }));
                }
            }
        }
        Ok(erases)
    }

    pub(in crate::live) fn masking_erased(&self, erased: &LineageErasures, memory: &Arc<MemoryBudget>) -> Result<Option<(Self, BTreeSet<VersionId>)>> {
        let mut events: Vec<(StoredEvent, Option<Timestamp>)> = Vec::new();
        let mut masked = false;
        let mut tombstones = BTreeSet::new();
        for (_, batch) in self.relation.iter() {
            for row in 0..batch.len() {
                let mut event = batch.view().read_event(row)?;
                let horizon = match batch.view().retry_horizon(row) {
                    Some(horizon) => Some(horizon),
                    None => receipt_horizon(&self.table, &event)?,
                };
                match stored_event_mask(erased, &self.table, &event) {
                    EventMask::Erase => {
                        event.operation = StoredOperation::Erase;
                        event.admission = None;
                        event.valid_time = Interval::ALL;
                        event.recency = None;
                        masked = true;
                    }
                    mask @ (EventMask::Delete | EventMask::Redact) if !matches!(event.operation, StoredOperation::Delete(_)) => {
                        tombstones.insert(VersionId {
                            iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
                        });
                        event.operation = if matches!(mask, EventMask::Redact) {
                            StoredOperation::Redacted
                        } else {
                            StoredOperation::DELETE
                        };
                        event.entity_key = None;
                        event.admission = None;
                        masked = true;
                    }
                    EventMask::Delete => {
                        let carried = event.operation != StoredOperation::DELETE;
                        if event.admission.take().is_some() || carried { masked = true; }
                        event.operation = StoredOperation::DELETE;
                    }
                    _ => {}
                }
                events.push((event, horizon));
            }
        }
        if !masked { return Ok(None); }
        let mut rebuilt = Self::new(self.table.clone(), self.trie.config());
        for group in events.chunk_by(|a, b| a.0.system_from == b.0.system_from) {
            let group_events: Vec<StoredEvent> = group.iter().map(|(event, _)| event.clone()).collect();
            let group_horizons: Vec<Option<Timestamp>> = group.iter().map(|(_, horizon)| *horizon).collect();
            let rows = IndexBatch::copy_events_with_retry_horizons(&group_events, &self.column_types, &group_horizons, memory)?;
            let write = TableWrite::new((*self.column_types).clone(), Some(rows)).with_declarations((*self.declared_columns).clone());
            rebuilt = rebuilt.append(&write, group_events[0].system_from)?;
        }
        Ok(Some((rebuilt, tombstones)))
    }

    pub(super) fn append_with_layout(&self, write: &TableWrite, system_time: Timestamp, pack: bool) -> Result<Self> {
        let mut next = self.with_appended_schema(&write.column_types, system_time)?;
        if !write.declared_columns.is_empty() {
            rtdb_format::relation_types::add_declarations(Arc::make_mut(&mut next.declared_columns), &write.declared_columns);
        }
        if let Some(batch) = &write.batch {
            self.validate_append(std::iter::once(batch.as_ref()), system_time)?;
            next.append_relation_batch(Arc::clone(batch), pack)?;
        }
        Ok(next)
    }

    /// Appends a contiguous group of writes to this table in one clone, one bulk trie insertion,
    /// one binary-key reservation, and one coalesced relation push.
    pub(crate) fn append_group(&self, writes: &[(&TableWrite, Timestamp)], pack: bool) -> Result<Self> {
        let Some(&(first_write, first_time)) = writes.first() else {
            return Ok(self.clone());
        };
        if writes.len() == 1 {
            return self.append_with_layout(first_write, first_time, pack);
        }
        let mut prev_time = self.last_system_time;
        let mut column_types = Arc::clone(&self.column_types);
        let mut declared_columns = Arc::clone(&self.declared_columns);
        for &(write, system_time) in writes {
            if prev_time.is_some_and(|previous| previous > system_time) {
                return Err(invalid("Live table system time moved backwards"));
            }
            prev_time = Some(system_time);
            if !absorbs_column_types(&column_types, &write.column_types) {
                column_types = Arc::new(merge_column_types(&column_types, &write.column_types));
            }
            if !write.declared_columns.is_empty() {
                rtdb_format::relation_types::add_declarations(Arc::make_mut(&mut declared_columns), &write.declared_columns);
            }
            if let Some(batch) = &write.batch {
                self.validate_append(std::iter::once(batch.as_ref()), system_time)?;
            }
        }
        let mut next = Self {
            table: self.table.clone(),
            relation: self.relation.clone(),
            row_count: self.row_count,
            lineage: self.lineage.clone(),
            column_types,
            declared_columns,
            trie: self.trie.clone(),
            binary_keys: self.binary_keys.clone(),
            last_system_time: prev_time,
            located: LocatedLeaves::default(),
        };
        let first_new_row = next.row_count;
        let mut running_row = first_new_row;
        let mut incoming: Vec<(u32, Arc<IndexBatch>)> = Vec::with_capacity(writes.len());
        let mut batch_refs: Vec<&IndexBatch> = Vec::with_capacity(writes.len());
        for &(write, _) in writes {
            let Some(batch) = &write.batch else { continue; };
            let count = u32::try_from(batch.len()).map_err(invalid)?;
            if count == 0 { continue; }
            let end_row = running_row.checked_add(count).ok_or_else(|| invalid("Live table exceeds u32 row address space"))?;
            incoming.push((running_row, Arc::clone(batch)));
            batch_refs.push(batch.as_ref());
            running_row = end_row;
        }
        let total_added = running_row - first_new_row;
        if total_added == 0 {
            return Ok(next);
        }
        if let Some(keys) = &mut next.binary_keys && !keys.append_batches(&batch_refs)? {
            next.binary_keys = None;
        }
        next.relation.push_group(&incoming, pack);
        next.row_count = running_row;
        let flat_chunks: Vec<(u32, &[EventHeader])> = next.relation.iter()
            .map(|(start, batch)| (*start, batch.headers()))
            .collect();
        next.trie = next.trie.add_range(&FlatIids(&flat_chunks), first_new_row, total_added)?;
        next.lineage.append(next.row_count);
        Ok(next)
    }

    /// This table followed by every batch of `newer`, a later segment's rows of the same table, in apply order.
    pub(super) fn merged_with(&self, newer: &LiveTable) -> Result<Self> {
        let system_time = newer.last_system_time.or(self.last_system_time).unwrap_or(Timestamp::MIN);
        let mut next = self.with_appended_schema(&newer.column_types, system_time)?;
        if !newer.declared_columns.is_empty() {
            rtdb_format::relation_types::add_declarations(Arc::make_mut(&mut next.declared_columns), &newer.declared_columns);
        }
        for (_, batch) in newer.relation.iter() {
            next.append_relation_batch(Arc::clone(batch), false)?;
        }
        Ok(next)
    }

    pub(super) fn with_appended_schema(&self, column_types: &StructFields<LogicalType>, system_time: Timestamp) -> Result<Self> {
        if self.last_system_time.is_some_and(|previous| previous > system_time) {
            return Err(invalid("Live table system time moved backwards"));
        }
        let column_types = if absorbs_column_types(&self.column_types, column_types) {
            Arc::clone(&self.column_types)
        } else {
            Arc::new(merge_column_types(&self.column_types, column_types))
        };
        Ok(Self {
            table: self.table.clone(), relation: self.relation.clone(), row_count: self.row_count,
            lineage: self.lineage.clone(), column_types, declared_columns: Arc::clone(&self.declared_columns), trie: self.trie.clone(),
            binary_keys: self.binary_keys.clone(), last_system_time: Some(system_time), located: LocatedLeaves::default(),
        })
    }

    pub(super) fn validate_append<'a>(
        &self, batches: impl Iterator<Item = &'a IndexBatch>, system_time: Timestamp,
    ) -> Result<()> {
        for batch in batches {
            if batch.view().has_entity_keys() || batch.view().has_commit_positions() {
                return Err(invalid("The table write has a retired event layout"));
            }
            if !batch.has_system_time(system_time) {
                return Err(invalid("Imported event system time differs from its transaction"));
            }
        }
        Ok(())
    }

    pub(super) fn append_relation_batch(&mut self, batch: Arc<IndexBatch>, pack: bool) -> Result<()> {
        let count = u32::try_from(batch.len()).map_err(invalid)?;
        if count == 0 { return Ok(()); }
        let first_new_row = self.row_count;
        let row_count = first_new_row.checked_add(count).ok_or_else(|| invalid("Live table exceeds u32 row address space"))?;
        let trie = self.trie.add_range(&AppendIids { table: self, batch: &batch }, first_new_row, count)?;
        if let Some(keys) = &mut self.binary_keys && !keys.append(&batch)? {
            self.binary_keys = None;
        }
        self.relation.push(first_new_row, batch, pack);
        self.row_count = row_count;
        self.trie = trie;
        self.lineage.append(self.row_count);
        Ok(())
    }
    pub fn ordered_events(&self) -> Result<Vec<EventRow<RowSource>>> {
        self.trie.sorted_rows(self)?.into_iter().map(|row| {
            let source = self.row(row)?;
            Ok(EventRow { header: source.header()?, source })
        }).collect()
    }
    pub fn ordered_events_in(&self, credit: &Credit) -> Result<FundedVec<EventRow<RowSource>>> {
        credit.charge((self.row_count as usize).saturating_mul(std::mem::size_of::<u32>()))?;
        let rows = self.trie.sorted_rows(self)?;
        let mut events = try_funded_vec_with_capacity(rows.len(), credit.allocator())?;
        for row in rows {
            let source = self.row(row)?;
            try_push(&mut events, EventRow { header: source.header()?, source })?;
        }
        Ok(events)
    }
    /// Whether a delete of this table carries erasure units.
    pub fn carries_delete_units(&self) -> bool {
        self.batches().any(|batch| batch.arrow().column_by_name(rtdb_format::event::DELETE_UNITS_FIELD).is_some())
    }

    pub fn block_pages(&self, memory: &Arc<MemoryBudget>) -> Result<BlockPages<'_>> {
        let _reservation = memory.reserve(self.relation.len().checked_mul(64).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("Invalid block page inventory size"))?)?;
        let include_origins = self.relation.iter().any(|(_, batch)| batch.view().has_origin_column());
        let redacted_leg = self.relation.iter().any(|(_, batch)| batch.view().has_redacted_leg());
        let recency = !self.relation.is_empty() && self.relation.iter().all(|(_, batch)| batch.arrow().column_by_name("_recency").is_some());
        let (schema, schema_reservation) = rtdb_format::batch::owned_live_event_schema(&self.column_types, recency, redacted_leg, memory)?;
        // Run ends inside a PUT still go through the live index's plain union admission.
        if let Ok(op) = schema.field_with_name("op") && has_run_end(op.data_type()) {
            from_field(op)?;
        }
        let include_positions = self.relation.iter().any(|(_, batch)| batch.view().has_position_column());
        let evidence: Vec<_> = [
            rtdb_format::event::write_admission_field(),
            rtdb_format::event::delete_units_field(),
            rtdb_format::event::retry_horizon_field(),
        ].into_iter()
            .filter(|field| self.relation.iter().any(|(_, batch)| batch.arrow().column_by_name(field.name()).is_some())).collect();
        let schema = if include_origins || include_positions || !evidence.is_empty() {
            let mut fields = schema.fields().to_vec();
            if include_origins {
                fields.push(Arc::new(rtdb_format::event::event_origin_field()));
            }
            if include_positions { fields.push(Arc::new(rtdb_format::event::event_position_field())); }
            fields.extend(evidence.into_iter().map(Arc::new));
            arrow_schema::Schema::new(fields)
        } else { schema };
        let sources: Option<Vec<_>> = (!recency && self.relation.iter().all(|(_, batch)| batch.arrow().schema_ref().as_ref() == &schema))
            .then(|| self.relation.iter().map(|(_, batch)| batch.funded()).collect());
        let (schema, _schema_reservation) = match sources.as_ref().and_then(|batches| batches.first()) {
            Some(batch) => (Arc::clone(batch.schema()), None),
            None => (Arc::new(schema), Some(schema_reservation)),
        };
        Ok(BlockPages { table: self, sources, schema, include_origins, recency, redacted_leg, memory: Arc::clone(memory), _reservation, _schema_reservation })
    }
    /// The table's statistics, its column sketches hashed under `seed`.
    /// Whether this table holds an erase, whose subject's earlier rows a sketch over the table may have taken in.
    pub fn holds_erase(&self) -> Result<bool> {
        for batch in self.batches() {
            for row in 0..batch.len() {
                if batch.header(row)?.op == EventOp::Erase { return Ok(true); }
            }
        }
        Ok(false)
    }

    pub fn block_metadata(&self, seed: rtdb_value::id::StatsSeed) -> Result<(TableMeta, Option<Arc<MemoryReservation>>)> {
        self.block_metadata_with_sketches(None, seed)
    }

    /// `seed` begins a fold; an extended `previous` keeps the seed it was begun with.
    pub fn block_metadata_with_sketches(&self, previous: Option<(&rtdb_format::hll::EventSketches, u32)>, seed: rtdb_value::id::StatsSeed) -> Result<(TableMeta, Option<Arc<MemoryReservation>>)> {
        let (hlls, reservation) = if let Some((_, first)) = self.relation.first() {
            let budget = first.arrow_reservation().budget();
            let budget = budget.snapshot_budget().unwrap_or(budget);
            let sketches = match previous {
                Some((previous, rows)) => previous.extend(self.batches_from(rows).map(|(batch, start)| (batch.arrow(), start..batch.len())), budget)?,
                None => rtdb_format::hll::EventSketches::new(self.batches().map(|batch| (batch.arrow(), 0..batch.len())), budget, seed)?,
            };
            let (hlls, reservation) = sketches.into_columns();
            (hlls, Some(reservation))
        } else {
            (BTreeMap::new(), None)
        };
        let metadata = TableMeta { column_types: self.column_types.as_ref().clone(), declared_columns: self.declared_columns.as_ref().clone(), row_count: i64::from(self.row_count), hlls, sketches_dropped: None, sketched: rtdb_catalog::SketchGeneration::default() };
        Ok((metadata, reservation))
    }
}

impl IidReader for LiveTable {
    fn iid(&self, row: u32) -> Result<Iid> { self.header(row).map(|header| header.iid) }
}

pub(super) struct AppendIids<'a> {
    pub(super) table: &'a LiveTable,
    pub(super) batch: &'a IndexBatch,
}

impl IidReader for AppendIids<'_> {
    fn iid(&self, row: u32) -> Result<Iid> {
        if let Some(offset) = row.checked_sub(self.table.row_count) {
            return self.batch.header(offset as usize).map(|header| header.iid);
        }
        self.table.iid(row)
    }
}

/// Contiguous L1-friendly header directory used during bulk trie insertion to avoid repeated
/// `imbl::Vector` radix-tree lookups on every leaf comparison and split.
struct FlatIids<'a>(&'a [(u32, &'a [EventHeader])]);

impl IidReader for FlatIids<'_> {
    fn iid(&self, row: u32) -> Result<Iid> {
        let idx = self.0.partition_point(|&(start, _)| start <= row)
            .checked_sub(1)
            .ok_or_else(|| invalid("Live table row has no owning batch"))?;
        let (start, headers) = self.0[idx];
        headers.get((row - start) as usize)
            .map(|header| header.iid)
            .ok_or_else(|| invalid("Live table row exceeds its owning batch"))
    }
}

pub struct BlockPages<'a> {
    pub(super) table: &'a LiveTable,
    pub(super) sources: Option<Vec<&'a FundedBatch>>,
    pub(super) schema: SchemaRef,
    pub(super) include_origins: bool,
    pub(super) recency: bool,
    pub(super) redacted_leg: bool,
    pub(super) memory: Arc<MemoryBudget>,
    pub(super) _reservation: Arc<MemoryReservation>,
    pub(super) _schema_reservation: Option<Arc<MemoryReservation>>,
}

impl BlockPages<'_> {
    pub fn live_table(&self) -> &LiveTable { self.table }
    /// The captured layout every copied page has, which is also the layout of a table with no rows.
    pub fn schema(&self) -> &SchemaRef { &self.schema }

    /// Writes a leaf's distinct, ordered rows using the captured table layout.
    pub fn copy(&self, rows: &[u32]) -> Result<FundedBatch> {
        if let Some(sources) = &self.sources {
            let bytes = rows.len().checked_mul(32).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(|| invalid("Invalid block row selection size"))?;
            let result = self.memory.reserve(bytes).and_then(|_scratch| {
                let positions = rows.iter().map(|&row| {
                    let (index, offset) = self.table.relation.last_started(row)
                        .ok_or_else(|| invalid("Live table row has no owning batch"))?;
                    Ok((index, offset as usize))
                }).collect::<Result<Vec<_>>>()?;
                FundedBatch::interleave_distinct_rows(sources, &positions, &self.memory)
            });
            match result {
                Ok(batch) => return Ok(batch),
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => (),
                Err(error) => return Err(error),
            }
        }
        if self.sources.is_none() {
            match self.copy_relayout(rows) {
                Ok(Some(batch)) => return Ok(batch),
                Ok(None) => (),
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => (),
                Err(error) => return Err(error),
            }
        }
        let base = rows.len().checked_mul(std::mem::size_of::<EventRef<'_>>())
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("Page row allocation overflow"))?;
        let bound = self.table.column_types.iter().try_fold(base, |bytes, (name, ty)| {
            bytes.checked_add(document_type_bytes(name, ty, None)?).ok_or_else(|| invalid("Page schema allocation overflow"))
        })?;
        let _scratch = self.memory.reserve(bound)?;
        let events = rows.iter().map(|&row| {
            let (chunk, offset) = self.table.locate_row(row)?;
            let batch = self.table.chunk(chunk)?;
            batch.view().event_ref(offset as usize, batch.put_field_types())
        }).collect::<Result<Vec<_>>>()?;
        let fields = Some(self.table.column_types.as_ref().clone());
        let batch = if self.redacted_leg {
            rtdb_format::batch::copy_compaction_batch(&events, fields, None, self.recency, true, None, &self.memory)?
        } else {
            owned_event_batch(&events, fields, true, &self.memory)?
        };
        let batch = if self.include_origins && batch.as_record_batch().column_by_name(rtdb_format::event::EVENT_ORIGIN_FIELD).is_none() {
            rtdb_format::batch::append_origins(&batch, std::iter::repeat_n(None, events.len()), &self.memory)?
        } else {
            batch
        };
        rtdb_format::batch::with_evidence_columns(batch, &self.schema, &self.memory)
    }

    pub(super) fn copy_relayout(&self, rows: &[u32]) -> Result<Option<FundedBatch>> {
        if rows.is_empty() { return Ok(None); }
        let bound = rows.len().checked_mul(96).and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| invalid("Invalid block row selection size"))?;
        let _selection = self.memory.reserve(bound)?;
        let mut selected = BTreeMap::<usize, Vec<usize>>::new();
        let mut positions = Vec::with_capacity(rows.len());
        for &row in rows {
            let (chunk, offset) = self.table.locate_row(row)?;
            selected.entry(chunk).or_default().push(offset as usize);
            positions.push((chunk, offset as usize));
        }
        let mut reservation = Vec::new();
        let mut aligned = Vec::with_capacity(selected.len());
        let mut slots = BTreeMap::new();
        for (chunk, rows) in selected {
            let input = self.table.chunk(chunk)?.arrow();
            let Some(columns) = self.align_chunk(input, &rows, &mut reservation)? else { return Ok(None); };
            slots.insert(chunk, aligned.len());
            aligned.push(columns);
        }
        let positions = positions.into_iter().map(|(chunk, row)| Some((slots[&chunk], row))).collect::<Vec<_>>();
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for (index, field) in self.schema.fields().iter().enumerate() {
            let arrays = aligned.iter().map(|columns| columns[index].as_ref()).collect::<Vec<_>>();
            let column = if field.name() == "op" {
                self.copy_operations(field, &arrays, &positions)?
            } else {
                copy_block_column(field, &arrays, &positions, &self.memory)?
            };
            columns.push(column);
        }
        FundedBatch::from_columns(Arc::clone(&self.schema), columns, rows.len()).map(Some)
    }

    pub(super) fn copy_operations(
        &self, field: &Field, arrays: &[&dyn Array], positions: &[Option<(usize, usize)>],
    ) -> Result<FundedColumn> {
        let DataType::Union(legs, UnionMode::Dense) = field.data_type() else { return Err(invalid("Live operations must be a union")); };
        let ops = arrays.iter().map(|array| array.as_any().downcast_ref::<UnionArray>()
            .ok_or_else(|| invalid("Live operations must be a union"))).collect::<Result<Vec<_>>>()?;
        let credit = Credit::with_chunk(&self.memory, 0);
        let mut picks = vec![Vec::new(); legs.len()];
        let mut tags = FundedBufferBuilder::<i8>::with_capacity(&credit, positions.len())?;
        let mut offsets = FundedBufferBuilder::<i32>::with_capacity(&credit, positions.len())?;
        for &(source, row) in positions.iter().flatten() {
            let tag = ops[source].type_id(row);
            let index = legs.iter().position(|(candidate, _)| candidate == tag)
                .ok_or_else(|| invalid("Live operations have an unknown leg"))?;
            tags.append(tag)?;
            offsets.append(i32::try_from(picks[index].len()).map_err(invalid)?)?;
            picks[index].push(Some((source, ops[source].value_offset(row))));
        }
        let children = legs.iter().zip(picks).map(|((tag, field), picks)| {
            if field.data_type() == &DataType::Null {
                return FundedColumn::bufferless(Arc::new(NullArray::new(picks.len())));
            }
            let DataType::Struct(fields) = field.data_type() else { return Err(invalid("Live put must be a struct")); };
            let puts = ops.iter().map(|op| op.child(tag).as_any().downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Live put must be a struct"))).collect::<Result<Vec<_>>>()?;
            let columns = fields.iter().enumerate().map(|(index, field)| {
                let arrays = puts.iter().map(|put| put.column(index).as_ref()).collect::<Vec<_>>();
                copy_block_column(field, &arrays, &picks, &self.memory)
            }).collect::<Result<Vec<_>>>()?;
            FundedColumn::from_struct(fields.clone(), columns, None, picks.len())
        }).collect::<Result<Vec<_>>>()?;
        FundedColumn::from_union(legs.clone(), tags.finish_scalar(), Some(offsets.finish_scalar()), children)
    }

    pub(super) fn align_chunk(
        &self, input: &RecordBatch, selected: &[usize], scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<Vec<ArrayRef>>> {
        if input.schema_ref().fields().iter().any(|field| self.schema.index_of(field.name()).is_err()) {
            return Ok(None);
        }
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let source = input.schema_ref().column_with_name(field.name());
            let array = match source {
                Some((index, source)) if source == field.as_ref() && field.name() != "op" => Arc::clone(input.column(index)),
                Some((index, source)) if field.name() == "op" => {
                    let Some(array) = self.align_operations(source, input.column(index), field, selected, scratch)? else { return Ok(None); };
                    array
                }
                None if [
                    rtdb_format::event::EVENT_ORIGIN_FIELD, rtdb_format::event::WRITE_ADMISSION_FIELD,
                    rtdb_format::event::DELETE_UNITS_FIELD, rtdb_format::event::RETRY_HORIZON_FIELD,
                ].contains(&field.name().as_str()) => {
                    let bytes = input.num_rows().checked_mul(64).and_then(|bytes| bytes.checked_add(1024))
                        .ok_or_else(|| invalid("Page row allocation overflow"))?;
                    scratch.push(self.memory.reserve(bytes)?);
                    arrow_array::new_null_array(field.data_type(), input.num_rows())
                }
                _ => return Ok(None),
            };
            columns.push(array);
        }
        Ok(Some(columns))
    }

    pub(super) fn align_operations(
        &self, source: &Field, array: &ArrayRef, target: &Field, selected: &[usize],
        scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<ArrayRef>> {
        let DataType::Union(source_legs, UnionMode::Dense) = source.data_type() else { return Ok(None); };
        let DataType::Union(target_legs, UnionMode::Dense) = target.data_type() else { return Ok(None); };
        let mut target_tags = [0; 128];
        let mut remap = false;
        for (source_tag, field) in source_legs.iter() {
            let Some((target_tag, _)) = target_legs.iter().find(|(_, target)| target.name() == field.name()) else { return Ok(None); };
            target_tags[source_tag as usize] = target_tag;
            remap |= source_tag != target_tag;
        }
        let ops = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Live operations must be a union"))?;
        let mut children = Vec::with_capacity(target_legs.len());
        for (_, target) in target_legs.iter() {
            let Some((source_tag, source)) = source_legs.iter().find(|(_, source)| source.name() == target.name()) else {
                children.push(arrow_array::new_empty_array(target.data_type()));
                continue;
            };
            let source_array = ops.child(source_tag);
            if target.name() == "put" {
                if (remap && source != target) || has_run_end(target.data_type()) || source_array.null_count() != 0
                    || selected.iter().any(|&row| ops.type_id(row) == source_tag
                        && !rtdb_format::batch::can_copy_put_cell(source, source_array.as_ref(), ops.value_offset(row))) {
                    return Ok(None);
                }
            }
            let aligned = if source == target {
                Arc::clone(source_array)
            } else {
                let Ok(bound) = event_relayout_bound(source_array.as_ref(), source, target) else { return Ok(None); };
                scratch.push(self.memory.reserve(bound)?);
                let Ok((field, aligned)) = relayout_event_column(Arc::clone(source_array), source, target) else { return Ok(None); };
                if field != **target { return Ok(None); }
                aligned
            };
            children.push(aligned);
        }
        let tags = if remap {
            let bytes = ops.len().checked_add(1024).ok_or_else(|| invalid("Page operation allocation overflow"))?;
            scratch.push(self.memory.reserve(bytes)?);
            ops.type_ids().iter().map(|&tag| target_tags[tag as usize]).collect::<Vec<_>>().into()
        } else {
            ops.type_ids().clone()
        };
        let array = UnionArray::try_new(target_legs.clone(), tags, ops.offsets().cloned(), children).map_err(invalid)?;
        Ok(Some(Arc::new(array)))
    }
}

pub(super) fn copy_block_column(
    field: &Field, arrays: &[&dyn Array], positions: &[Option<(usize, usize)>], memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = positions.iter().flatten().try_fold(4096usize, |bytes, &(source, row)| {
        estimate_event_copy_cell_bytes(field, arrays[source], row)?.checked_mul(4)
            .and_then(|size| bytes.checked_add(size)).ok_or_else(|| invalid("Page row allocation overflow"))
    })?;
    let mut charge = memory.reserve(bound)?;
    let built = copy_event_cells(arrays, positions)?;
    let retained = built.get_array_memory_size();
    let grant = Arc::get_mut(&mut charge).expect("block column owns its reservation");
    if retained <= grant.bytes() { grant.shrink_to(retained)?; } else { grant.grow_to(retained)?; }
    FundedColumn::admit_transport(built, charge, None)
}

pub(super) fn has_run_end(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(..) => true,
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| has_run_end(field.data_type())),
        DataType::Struct(fields) => fields.iter().any(|field| has_run_end(field.data_type())),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) => has_run_end(field.data_type()),
        _ => false,
    }
}

fn receipt_horizon(table: &TableRef, event: &StoredEvent) -> Result<Option<Timestamp>> {
    if *table != rtdb_fold_core::temporal::time_map::receipts_table() { return Ok(None); }
    let StoredOperation::Put(document) = &event.operation else { return Ok(None); };
    let Some(Value::Binary(key)) = document.get(rtdb_fold_core::temporal::time_map::RECEIPT_KEY) else { return Ok(None); };
    rtdb_value::retry_identity::RetryIdentity::horizon_of_ledger_bytes(key)
}
