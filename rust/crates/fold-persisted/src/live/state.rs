use rtdb_value::ordered::StructFields;
use rtdb_value::error::{BusyKind, Kind};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, ArrayRef, NullArray, RecordBatch, StructArray, UnionArray};
use arrow_schema::{DataType, Field, SchemaRef, UnionMode};
use rtdb_columnar::{FundedBatch, FundedBufferBuilder, FundedColumn, copy_event_cells, estimate_event_copy_cell_bytes, event_relayout_bound, from_field, relayout_event_column};
use rtdb_budget::credit::{Credit, FundedVec, try_funded_vec_with_capacity, try_push};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_format::batch::owned_event_batch;
use rtdb_format::trie::{Bucketer, EventRow, MemoryHashTrie, TrieConfig, TrieNode};
use rtdb_index::projection::VersionId;
use {
    rtdb_value::{coord::Version, position::TransactionKey, error::{Anomaly, Result}, id::{EntityId, Iid, IidReader, TableIids, TableRef}, time::{EventHeader, EventOp, EventPosition, Interval, RowVersion}, logical::LogicalType, timestamp::Timestamp, value::Value},
};

use crate::live::prepared_order::{same_stage_order, shift_metadata_position};
use crate::live::{IndexBatch, LiveRelation, LiveRowLineage, RowSource};
use crate::catalog::TableMeta;
use crate::snapshot::{EventMask, stored_event_mask, unit_mask_columns};
use rtdb_format::relation_types::{absent_type, declare_column_types, merge_column_types};

#[derive(Clone, Debug)]
pub struct LiveTable {
    table: TableRef,
    relation: LiveRelation,
    row_count: u32,
    lineage: LiveRowLineage,
    column_types: Arc<StructFields<LogicalType>>,
    declared_columns: Arc<StructFields<LogicalType>>,
    trie: MemoryHashTrie,
    binary_keys: Option<BinaryKeys>,
    last_system_time: Option<Timestamp>,
    located: LocatedLeaves,
}

/// Ordered nominations of binary entity identities held by a live table.
/// The immutable directory shares its prefix between versions of the live relation.
#[derive(Clone, Debug, Default)]
struct BinaryKeys {
    entries: imbl::OrdMap<(Arc<[u8]>, Iid), Arc<MemoryReservation>>,
    bytes: u64,
}

impl BinaryKeys {
    fn for_table(table: &TableRef) -> Option<Self> {
        let name = table.table.strip_suffix("$units").unwrap_or(&table.table);
        (rtdb_typed::model::typed_table(&table.schema, name)
            || *table == rtdb_fold_core::temporal::time_map::receipts_table()).then(Self::default)
    }

    fn append(&mut self, batch: &IndexBatch) -> Result<bool> {
        let memory = batch.arrow_reservation().budget();
        for (row, header) in batch.headers().iter().enumerate() {
            if header.op != EventOp::Put { continue; }
            let event = batch.view().borrow_event(row)?;
            let Some((field, array, offset)) = event.put_column("_id") else { continue; };
            let id = rtdb_columnar::ColumnReader::new(field)?.read_owned_entity_id(array, offset)?;
            let Some(rtdb_columnar::EntityIdRef::Binary(bytes)) = id else { return Ok(false); };
            let reserved = memory.reserve(bytes.len().saturating_add(128))?;
            let key = (Arc::<[u8]>::from(bytes), header.iid);
            if !self.entries.contains_key(&key) {
                self.bytes = self.bytes.saturating_add(reserved.bytes() as u64);
                self.entries.insert(key, reserved);
            }
        }
        Ok(true)
    }

    fn range<'a>(&'a self, lo: &[u8], hi: &[u8]) -> impl DoubleEndedIterator<Item = (&'a [u8], Iid)> + use<'a> {
        let lower = Included((Arc::<[u8]>::from(lo), Iid::MIN));
        let upper = if hi.is_empty() { Unbounded } else { Excluded((Arc::<[u8]>::from(hi), Iid::MIN)) };
        self.entries.range((lower, upper)).map(|((key, iid), _)| (key.as_ref(), *iid))
    }
}

/// A trie leaf's rows in iid order, each located in its table's relation with its header copied out.
#[derive(Debug)]
pub struct LocatedRows { pub located: Vec<(u32, u32)>, pub headers: Vec<EventHeader>, _reservation: Option<Arc<MemoryReservation>> }

/// The leaves a snapshot's scans have located, keyed by the leaf's address in the snapshot's own trie.
/// A clone starts empty so each snapshot releases its own located-row reservations when dropped.
#[derive(Debug, Default)]
struct LocatedLeaves(std::sync::Mutex<std::collections::HashMap<usize, Arc<LocatedRows>>>);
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
    fn locate_row(&self, row: u32) -> Result<(usize, u32)> {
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

    fn cached_located_rows(&self, leaf: &rtdb_format::trie::Leaf) -> Result<Option<Arc<LocatedRows>>> {
        let key = leaf as *const rtdb_format::trie::Leaf as usize;
        Ok(self.located.0.lock().map_err(|_| invalid("Located leaf cache is poisoned"))?.get(&key).cloned())
    }

    /// The budget that funds rows this table locates for its snapshot's readers: its data's own.
    fn shared_located_budget(&self) -> Option<&Arc<MemoryBudget>> { self.relation.first().map(|(_, batch)| batch.arrow_reservation().budget()) }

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
    fn locate_iid_rows(&self, leaf: &rtdb_format::trie::Leaf, iids: impl IntoIterator<Item = Iid>, memory: Option<&Arc<MemoryBudget>>) -> Result<Arc<LocatedRows>> {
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

    fn located_row_bytes(count: usize) -> Result<usize> {
        count.checked_mul(std::mem::size_of::<(u32, u32)>() + std::mem::size_of::<EventHeader>()).and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| invalid("Located leaf rows exceed addressable memory"))
    }

    fn copy_located_rows(&self, rows: &[u32], _reservation: Option<Arc<MemoryReservation>>) -> Result<Arc<LocatedRows>> {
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
    fn chunk(&self, index: usize) -> Result<&Arc<IndexBatch>> {
        Ok(&self.relation.get(index).ok_or_else(|| invalid("Live table chunk is absent"))?.1)
    }
    pub fn row(&self, row: u32) -> Result<RowSource> {
        let (index, offset) = self.locate_row(row)?;
        Ok(RowSource { batch: Arc::clone(self.chunk(index)?), row: offset as usize })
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
        let rows = leaf.map(|leaf| match prepaid {
            Some(memory) => self.located_rows_in(leaf, memory),
            // A snapshot that hasn't located the leaf yet, usually one a write just made, locates only this IID's rows.
            None => match self.cached_located_rows(leaf)? {
                Some(rows) => Ok(rows),
                None => self.locate_iid_rows(leaf, std::iter::once(iid), self.shared_located_budget()),
            },
        }).transpose()?;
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

    pub(super) fn masking_erased(&self, erased: &LineageErasures, memory: &Arc<MemoryBudget>) -> Result<Option<(Self, BTreeSet<VersionId>)>> {
        let mut events = Vec::new();
        let mut masked = false;
        let mut tombstones = BTreeSet::new();
        for (_, batch) in self.relation.iter() {
            for row in 0..batch.len() {
                let mut event = batch.view().read_event(row)?;
                match stored_event_mask(erased, &self.table, &event) {
                    EventMask::Erase => {
                        event.operation = StoredOperation::Erase;
                        event.valid_time = Interval::ALL;
                        event.recency = None;
                        masked = true;
                    }
                    mask @ (EventMask::Delete | EventMask::Redact) if !matches!(event.operation, StoredOperation::Delete) => {
                        tombstones.insert(VersionId {
                            iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
                        });
                        event.operation = if matches!(mask, EventMask::Redact) {
                            StoredOperation::Redacted
                        } else {
                            StoredOperation::Delete
                        };
                        event.entity_key = None;
                        masked = true;
                    }
                    _ => {}
                }
                events.push(event);
            }
        }
        if !masked { return Ok(None); }
        let mut rebuilt = Self::new(self.table.clone(), self.trie.config());
        for group in events.chunk_by(|a, b| a.system_from == b.system_from) {
            let rows = IndexBatch::copy_events(group, &self.column_types, memory)?;
            let write = TableWrite::new((*self.column_types).clone(), Some(rows)).with_declarations((*self.declared_columns).clone());
            rebuilt = rebuilt.append(&write, group[0].system_from)?;
        }
        Ok(Some((rebuilt, tombstones)))
    }

    fn append_with_layout(&self, write: &TableWrite, system_time: Timestamp, pack: bool) -> Result<Self> {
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

    fn with_appended_schema(&self, column_types: &StructFields<LogicalType>, system_time: Timestamp) -> Result<Self> {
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

    fn validate_append<'a>(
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

    fn append_relation_batch(&mut self, batch: Arc<IndexBatch>, pack: bool) -> Result<()> {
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
        let schema = if include_origins || include_positions {
            let mut fields = schema.fields().to_vec();
            if include_origins {
                fields.push(Arc::new(rtdb_format::event::event_origin_field()));
            }
            if include_positions { fields.push(Arc::new(rtdb_format::event::event_position_field())); }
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
        let metadata = TableMeta { column_types: self.column_types.as_ref().clone(), declared_columns: self.declared_columns.as_ref().clone(), row_count: i64::from(self.row_count), hlls, sketches_dropped: None, sketched: crate::catalog::SketchGeneration::default() };
        Ok((metadata, reservation))
    }
}

impl IidReader for LiveTable {
    fn iid(&self, row: u32) -> Result<Iid> { self.header(row).map(|header| header.iid) }
}

struct AppendIids<'a> {
    table: &'a LiveTable,
    batch: &'a IndexBatch,
}

impl IidReader for AppendIids<'_> {
    fn iid(&self, row: u32) -> Result<Iid> {
        if let Some(offset) = row.checked_sub(self.table.row_count) {
            return self.batch.header(offset as usize).map(|header| header.iid);
        }
        self.table.iid(row)
    }
}

pub struct BlockPages<'a> {
    table: &'a LiveTable,
    sources: Option<Vec<&'a FundedBatch>>,
    schema: SchemaRef,
    include_origins: bool,
    recency: bool,
    redacted_leg: bool,
    memory: Arc<MemoryBudget>,
    _reservation: Arc<MemoryReservation>,
    _schema_reservation: Option<Arc<MemoryReservation>>,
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
        if self.include_origins && batch.as_record_batch().column_by_name(rtdb_format::event::EVENT_ORIGIN_FIELD).is_none() {
            return rtdb_format::batch::append_origins(&batch, std::iter::repeat_n(None, events.len()), &self.memory);
        }
        Ok(batch)
    }

    fn copy_relayout(&self, rows: &[u32]) -> Result<Option<FundedBatch>> {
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

    fn copy_operations(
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

    fn align_chunk(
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
                None if field.name() == rtdb_format::event::EVENT_ORIGIN_FIELD => {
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

    fn align_operations(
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

fn copy_block_column(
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

fn has_run_end(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(..) => true,
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| has_run_end(field.data_type())),
        DataType::Struct(fields) => fields.iter().any(|field| has_run_end(field.data_type())),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) => has_run_end(field.data_type()),
        _ => false,
    }
}

#[derive(Clone, Debug)]
pub struct TableWrite {
    column_types: StructFields<LogicalType>,
    declared_columns: StructFields<LogicalType>,
    batch: Option<Arc<IndexBatch>>,
    /// The placement class this write declares for its table (SHARD-v1 §7); `Home` declares none.
    placement: rtdb_value::id::PlacementClass,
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
    Prepare(crate::meta::SideIndexStage),
    Drop,
}

#[derive(Clone, Debug)]
pub struct StagedWrite {
    tx_key: TransactionKey,
    predecessor: Option<TransactionKey>,
    tables: BTreeMap<TableRef, TableWrite>,
    labels: Vec<Vec<u8>>,
    renewed: std::collections::BTreeSet<TableRef>,
    /// SQL index edits of this batch, keyed by table and name.
    index_changes: BTreeMap<(TableRef, String), SqlIndexEdit>,
    /// The signed index entries this write derives, which applying it adds to the head sections.
    index: rtdb_index::section::IndexDelta,
    /// The automatic row deadline changes for this ordered write's head reservation.
    automatic_expiries: BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool>,
    segments: OnceLock<BTreeMap<TableRef, Arc<LiveTable>>>,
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
    pub fn register_tables(&self, catalog: &crate::catalog::TableCatalog) -> Result<crate::catalog::TableCatalog> {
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
    pub fn registers_tables(&self, catalog: &crate::catalog::TableCatalog) -> bool {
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

    fn shift_event_ordinals(&mut self, shift: u64, memory: &Arc<MemoryBudget>) -> Result<()> {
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

/// The rows above the last absorbed flush cut, in segments: each sealed segment ends at the cut that sealed it, and the
/// active segment takes every later apply. A flush cut freezes one segment and absorbs it once its files are published.
#[derive(Clone, Debug)]
pub struct LiveIndex {
    flushed: Option<TransactionKey>,
    latest_completed_tx: Option<TransactionKey>,
    sealed: imbl::Vector<LiveSegment>,
    active: LiveSegment,
    last_writes: BTreeMap<TableRef, TransactionKey>,
    batches: BTreeMap<u64, LiveBatch>,
    batch_times: BTreeMap<u64, Timestamp>,
    config: TrieConfig,
}

/// One unflushed batch's `rtdb$batches` row: its system time and the labels of the rows it wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBatch {
    pub t: Timestamp,
    pub labels: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, Default)]
struct LiveSegment {
    /// The first and last transactions applied to this segment.
    span: Option<(TransactionKey, TransactionKey)>,
    rows: u64,
    tables: imbl::OrdMap<TableRef, Arc<LiveTable>>,
    last_rows_at: imbl::OrdMap<TableRef, u64>,
    sections: imbl::OrdMap<rtdb_index::section::SectionKey, LiveSection>,
}

#[derive(Clone, Debug)]
struct LiveSection {
    entries: crate::index::HeadSection,
    /// Every write of this table in the generation was indexed in this segment.
    complete: bool,
}

impl LiveSegment {
    fn remove_split_table(&mut self, table: &TableRef) {
        if let Some(rows) = self.tables.remove(table) {
            self.rows -= u64::from(rows.row_count());
        }
        self.last_rows_at.remove(table);
    }

    fn meets_generation(&self, key: &rtdb_index::section::SectionKey) -> bool {
        self.last_rows_at.get(&key.table).is_some_and(|last| *last >= key.generation)
    }

    fn complete_section(&self, key: &rtdb_index::section::SectionKey) -> Option<&crate::index::HeadSection> {
        self.sections.get(key).filter(|section| section.complete).map(|section| &section.entries)
    }

    fn covers(&self, key: &rtdb_index::section::SectionKey) -> bool {
        !self.meets_generation(key) || self.complete_section(key).is_some()
    }

    fn retained_bytes(&self) -> u64 {
        self.tables.values().fold(0u64, |bytes, table| {
            bytes.saturating_add(table.relation.retained_bytes())
                .saturating_add(table.binary_keys.as_ref().map_or(0, |keys| keys.bytes))
        })
    }
}

/// The rows of one live segment, frozen for a flush cut that writes them as level-0 files.
#[derive(Clone, Debug)]
pub struct FrozenLive {
    flushed: Option<TransactionKey>,
    hi: TransactionKey,
    tables: imbl::OrdMap<TableRef, Arc<LiveTable>>,
    sections: imbl::OrdMap<rtdb_index::section::SectionKey, crate::index::HeadSection>,
    batches: BTreeMap<u64, LiveBatch>,
}

impl FrozenLive {
    /// The head sections of `table`'s indexes, each written beside the file the flush publishes for the table.
    pub fn sections<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = (&'a rtdb_index::section::SectionKey, &'a crate::index::HeadSection)> + 'a {
        self.sections.iter().filter(move |(key, _)| key.table == *table)
    }

    pub fn hi(&self) -> TransactionKey { self.hi }
    /// The cut the frozen rows sit above.
    pub fn flushed(&self) -> Option<TransactionKey> { self.flushed }
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, &Arc<LiveTable>)> { self.tables.iter() }
    /// Every frozen batch: the `rtdb$batches` rows the flush writes.
    pub fn batches(&self) -> &BTreeMap<u64, LiveBatch> { &self.batches }
    pub fn is_empty(&self) -> bool { self.tables.is_empty() }

    /// These rows with every version `erased` hides masked, so that a flush cut writes none of them into an object.
    pub fn masking_erased(&self, erased: &rtdb_fold_core::erasure::LineageErasures, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut tables = self.tables.clone();
        let mut tombstones: BTreeMap<TableRef, BTreeSet<VersionId>> = BTreeMap::new();
        for (table, live) in &self.tables {
            if erased.table(table).is_none()
                && unit_mask_columns(erased, table).iter().all(|&column| !live.column_types.contains_key(column))
            {
                continue;
            }
            if let Some((rebuilt, versions)) = live.masking_erased(erased, memory)? {
                tables.insert(table.clone(), Arc::new(rebuilt));
                tombstones.insert(table.clone(), versions);
            }
        }
        let routers = crate::index::masked_router_sections(erased);
        let sections = self.sections.iter().filter(|(key, _)| !routers.contains(&key.identity))
            .map(|(key, head)| {
                let local = tombstones.get(&key.table);
                let masked = head.masking(|version| {
                    crate::index::hidden(erased, &key.table, version) || local.is_some_and(|versions| versions.contains(version))
                });
                (key.clone(), masked)
            }).collect();
        Ok(Self { tables, sections, ..self.clone() })
    }

    /// These rows with every version their own erases hide masked: each erase event hides its iid's non-erase versions
    /// ordered at or below it, as a lineage erase does. A writer with no erase ledger, the classic engine's, masks its
    /// flush with these alone.
    pub fn masking_own_erases(&self, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut erased = rtdb_fold_core::erasure::LineageErasures::default();
        for (table, live) in &self.tables {
            for (iid, mark) in live.erases()? {
                erased.erase_through(table, iid, mark);
            }
        }
        if erased.is_empty() { return Ok(self.clone()); }
        self.masking_erased(&erased, memory)
    }
}

impl LiveIndex {
    /// An empty live index above `flushed`, the cut whose rows the catalog already holds.
    pub fn new(flushed: Option<TransactionKey>, config: TrieConfig) -> Self {
        Self { flushed, latest_completed_tx: flushed, sealed: imbl::Vector::new(), active: LiveSegment::default(),
            last_writes: BTreeMap::new(), batches: BTreeMap::new(), batch_times: BTreeMap::new(), config }
    }
    pub fn flushed(&self) -> Option<TransactionKey> { self.flushed }
    pub fn latest_completed_tx(&self) -> Option<TransactionKey> { self.latest_completed_tx }
    pub(crate) fn without_split_table(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        for segment in next.sealed.iter_mut() {
            segment.remove_split_table(table);
        }
        next.active.remove_split_table(table);
        next.last_writes.remove(table);
        next
    }

    pub fn row_count(&self) -> u64 {
        self.segments().fold(0u64, |rows, segment| rows.saturating_add(segment.rows))
    }
    pub fn live_batch_bytes(&self) -> u64 {
        self.segments().fold(0u64, |bytes, segment| bytes.saturating_add(segment.retained_bytes()))
    }
    /// The active segment's tables: everything applied since the last seal.
    pub fn tables(&self) -> &imbl::OrdMap<TableRef, Arc<LiveTable>> { &self.active.tables }
    /// Every segment of `table`, newest first.
    pub fn table_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> + 'a {
        std::iter::once(&self.active).chain(self.sealed.iter().rev()).filter_map(move |segment| segment.tables.get(table))
    }
    /// The head section of `key`'s index in each live segment that holds one, oldest first.
    /// Entries remain available to historical reads after maintenance of their projection stops.
    pub fn head_sections<'a>(&'a self, key: &'a rtdb_index::section::SectionKey) -> impl Iterator<Item = &'a crate::index::HeadSection> + 'a {
        self.segments().filter_map(move |segment| segment.sections.get(key).map(|section| &section.entries))
    }

    /// The evidence a segment can serve for a section read at the requested position.
    pub(crate) fn sections_at<'a>(
        &'a self, key: &'a rtdb_index::section::SectionKey, cut: u64,
    ) -> impl Iterator<Item = crate::index::LiveSectionRead<'a>> + 'a {
        self.section_sources_at(key, cut).filter_map(move |segment| {
            if let Some(section) = segment.complete_section(key) {
                return Some(crate::index::LiveSectionRead::Held(section));
            }
            segment.tables.get(&key.table).map(|rows| crate::index::LiveSectionRead::Missing(rows))
        })
    }

    /// Whether every unflushed segment holding rows of this table has a complete section for the index.
    pub(crate) fn covers_sections(&self, key: &rtdb_index::section::SectionKey) -> bool {
        self.segments().all(|segment| segment.covers(key))
    }

    /// How many live segments the cut at log position `cut` reads carry the head section of `key`'s index, and how many
    /// lack it: a segment counts when it holds rows of the index's table, begins at or below `cut` and wrote rows of the table at or above
    /// the index's generation (an older one holds none of its entries). Unflushed rows are evidence only through a
    /// complete head section; a segment's row count is not.
    pub fn section_coverage(&self, key: &rtdb_index::section::SectionKey, cut: u64) -> (u64, u64) {
        let (mut held, mut missing) = (0u64, 0u64);
        for segment in self.section_sources_at(key, cut) {
            if segment.complete_section(key).is_some() { held += 1 } else { missing += 1 }
        }
        (held, missing)
    }

    fn section_sources_at<'a>(
        &'a self, key: &'a rtdb_index::section::SectionKey, cut: u64,
    ) -> impl Iterator<Item = &'a LiveSegment> + 'a {
        self.segments().filter(move |segment| {
            segment.span.is_some_and(|(first, _)| u64::try_from(first.tx_id.0).unwrap_or(0) <= cut)
                && segment.meets_generation(key)
        })
    }

    /// Every table with live rows, once each.
    pub fn table_names(&self) -> impl Iterator<Item = &TableRef> {
        let mut seen = std::collections::BTreeSet::new();
        self.segments().flat_map(|segment| segment.tables.keys()).filter(move |table| seen.insert(*table))
    }

    fn segments(&self) -> impl Iterator<Item = &LiveSegment> { self.sealed.iter().chain(std::iter::once(&self.active)) }

    /// The live rows of `table` a publication with tail `(lo, hi]` moves into its file: those of every segment the
    /// tail spans, which a flush cut froze, so writer and follower find the same ones.
    pub fn tail_tables(&self, table: &TableRef, lo: rtdb_value::position::TxId, hi: rtdb_value::position::TxId) -> Vec<Arc<LiveTable>> {
        self.segments().filter(|segment| segment.span.is_some_and(|(first, last)| first.tx_id > lo && last.tx_id <= hi))
            .filter_map(|segment| segment.tables.get(table).cloned())
            .filter(|table| table.row_count() > 0)
            .collect()
    }

    /// The tables with rows at or below `hi`: those a flush cut at `hi` publishes, all of which must be published
    /// before the cut is absorbed.
    pub fn tables_through(&self, hi: rtdb_value::position::TxId) -> std::collections::BTreeSet<TableRef> {
        self.segments().filter(|segment| segment.span.is_some_and(|(first, _)| first.tx_id <= hi))
            .flat_map(|segment| segment.tables.iter())
            .filter(|(_, table)| table.row_count() > 0)
            .map(|(table, _)| table.clone())
            .collect()
    }

    pub fn apply(&self, staged: &StagedWrite) -> Result<Self> {
        if staged.predecessor != self.latest_completed_tx { return Err(invalid("Staged transaction no longer follows this live index")); }
        let mut next = self.clone();
        let at = position(staged.tx_key)?;
        let system_time = staged.tx_key.system_time;
        for (table, write) in &staged.tables {
            let updated = match self.active.tables.get(table) {
                Some(table) => table.append_with_layout(write, system_time, true)?,
                None => LiveTable::new(table.clone(), self.config).append(write, system_time)?,
            };
            next.active.tables.insert(table.clone(), Arc::new(updated));
            next.last_writes.insert(table.clone(), staged.tx_key);
            if write.row_count() > 0 {
                next.active.last_rows_at.insert(table.clone(), at);
            }
        }
        for (key, section) in self.active.sections.iter().filter(|(key, section)| {
            section.complete
                && at >= key.generation
                && staged.tables.get(&key.table).is_some_and(|write| write.row_count() > 0)
                && !staged.index.contains_key(*key)
        }) {
            next.active.sections.insert(key.clone(), LiveSection { entries: section.entries.clone(), complete: false });
        }
        for (key, delta) in &staged.index {
            let entries = self.active.sections.get(key).map(|section| section.entries.clone()).unwrap_or_default();
            let complete = self.active.covers(key);
            next.active.sections.insert(key.clone(), LiveSection { entries: entries.applied(delta), complete });
        }
        next.active.rows = next.active.rows.checked_add(staged.row_count()?).ok_or_else(|| invalid("Live row count overflow"))?;
        next.active.span = Some((self.active.span.map_or(staged.tx_key, |(first, _)| first), staged.tx_key));
        next.batches.insert(at, LiveBatch { t: system_time, labels: staged.labels.clone() });
        next.batch_times.insert(at, system_time);
        next.latest_completed_tx = Some(staged.tx_key);
        Ok(next)
    }


    /// Seals the active segment at the head, so later applies start a new one and a cut at the head can be frozen while
    /// they continue.
    pub fn seal(&self) -> Self {
        if self.active.span.is_none() { return self.clone(); }
        let mut next = self.clone();
        next.sealed.push_back(std::mem::take(&mut next.active));
        next
    }

    /// The live index split at `hi`: rows at or below `hi` are frozen for a flush cut.
    /// `hi` must end a segment, and the rows at or below it must lie in one segment: absorb an earlier cut first.
    pub fn freeze(&self, hi: TransactionKey) -> Result<FrozenLive> {
        let mut frozen = None;
        for segment in self.segments() {
            let Some((first, last)) = segment.span else { continue; };
            if first.tx_id > hi.tx_id { continue; }
            if last.tx_id > hi.tx_id { return Err(invalid("A flush cut must end a live segment")); }
            if frozen.replace(segment).is_some() { return Err(invalid("An earlier flush cut has not been absorbed")); }
        }
        if self.latest_completed_tx.is_none_or(|head| head.tx_id < hi.tx_id) {
            return Err(invalid("A flush cut cannot lie above the live head"));
        }
        let batches = self.batches.range(..=position(hi)?).map(|(position, batch)| (*position, batch.clone())).collect();
        Ok(FrozenLive {
            flushed: self.flushed, hi,
            tables: frozen.map(|segment| segment.tables.clone()).unwrap_or_default(),
            sections: frozen.into_iter().flat_map(|segment| &segment.sections)
                .filter(|(_, section)| section.complete)
                .map(|(key, section)| (key.clone(), section.entries.clone())).collect(),
            batches,
        })
    }

    /// Drops exactly the rows at or below `hi` (FL-1, FL-2); rows above stay.
    pub fn absorb(&self, hi: TransactionKey) -> Result<LiveIndex> {
        if self.flushed.is_some_and(|flushed| flushed.tx_id >= hi.tx_id) { return Ok(self.clone()); }
        if self.segments().filter_map(|segment| segment.span).any(|(first, last)| first.tx_id <= hi.tx_id && last.tx_id > hi.tx_id) {
            return Err(invalid("An absorbed cut must end a live segment"));
        }
        let mut next = self.clone();
        next.sealed = self.sealed.iter().filter(|segment| segment.span.is_some_and(|(first, _)| first.tx_id > hi.tx_id)).cloned().collect();
        if self.active.span.is_some_and(|(_, last)| last.tx_id <= hi.tx_id) { next.active = LiveSegment::default(); }
        let boundary = position(hi)?;
        next.batches = self.batches.range(boundary.saturating_add(1)..).map(|(position, batch)| (*position, batch.clone())).collect();
        next.batch_times = self.batch_times.range(boundary.saturating_add(1)..).map(|(position, time)| (*position, *time)).collect();
        next.last_writes.retain(|_, written| written.tx_id > hi.tx_id);
        next.flushed = Some(hi);
        Ok(next)
    }

    /// Every live event of `iid` in `table`, newest first.
    pub fn point(&self, table: &TableRef, iid: Iid, memory: &Arc<MemoryBudget>) -> Result<Vec<StoredEvent>> {
        let mut events = Vec::new();
        for segment in self.table_segments(table) {
            for source in segment.iid_sources(iid, memory)? { events.push(source?.1.event()?); }
        }
        Ok(events)
    }

    /// Highest position written per table since the last absorb: the catalog's `lastWrite`.
    pub fn last_writes(&self) -> &BTreeMap<TableRef, TransactionKey> { &self.last_writes }

    /// Every live batch above the last absorb: the unflushed part of `rtdb$batches`.
    pub fn batches(&self) -> &BTreeMap<u64, LiveBatch> { &self.batches }

    /// The system times of [`LiveIndex::batches`], for `time_map::lookup`.
    pub fn batch_times(&self) -> &BTreeMap<u64, Timestamp> { &self.batch_times }
}

fn position(key: TransactionKey) -> Result<u64> {
    u64::try_from(key.tx_id.0).map_err(|_| invalid("A live batch has a negative position"))
}

/// Whether `merge_column_types(table, appended)` would give `table` back unchanged, in field and leg order too.
fn absorbs_column_types(table: &StructFields<LogicalType>, appended: &StructFields<LogicalType>) -> bool {
    let appended_absent = absent_type(appended);
    appended.keys().all(|name| table.contains_key(name))
        && table.iter().all(|(name, ty)| identical_type(&ty.join(appended.get(name).unwrap_or(&appended_absent)), ty))
}

/// Whether two column-type maps are equal in the order of their fields and union legs at every depth too, which `==` ignores.
pub fn identical_types(left: &StructFields<LogicalType>, right: &StructFields<LogicalType>) -> bool {
    left.len() == right.len() && left.iter().zip(right.iter())
        .all(|((left_name, left), (right_name, right))| left_name == right_name && identical_type(left, right))
}

fn identical_type(left: &LogicalType, right: &LogicalType) -> bool {
    match (left, right) {
        (LogicalType::Struct(left), LogicalType::Struct(right)) => identical_types(left, right),
        (LogicalType::Union(left), LogicalType::Union(right)) =>
            left.len() == right.len() && left.iter().zip(right.iter()).all(|(left, right)| identical_type(left, right)),
        (LogicalType::List { kind: left_kind, element: left }, LogicalType::List { kind: right_kind, element: right }) =>
            left_kind == right_kind && identical_type(left, right),
        (LogicalType::Maybe(left), LogicalType::Maybe(right)) => identical_type(left, right),
        (LogicalType::RunEndEncoded { width: left_width, value: left }, LogicalType::RunEndEncoded { width: right_width, value: right }) =>
            left_width == right_width && identical_type(left, right),
        (LogicalType::Struct(_) | LogicalType::Union(_) | LogicalType::List { .. } | LogicalType::Maybe(_) | LogicalType::RunEndEncoded { .. }, _) => false,
        (LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_), _) => left == right,
    }
}

pub fn document_type_bytes(name: &str, ty: &LogicalType, previous: Option<&LogicalType>) -> Result<usize> {
    ty.retained_bytes()?.checked_add(previous.map_or(Ok(0), LogicalType::retained_bytes)?)
        .and_then(|bytes| bytes.checked_add(name.len())).and_then(|bytes| bytes.checked_add(512))
        .and_then(|bytes| bytes.checked_mul(8)).ok_or_else(|| invalid("Declared schema size overflow"))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_LIVE_INDEX, message.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::RecordBatch;

    #[test]
    fn a_frozen_cut_masks_unit_versions_and_their_signed_entries_without_a_resolution() {
        use rtdb_index::section::{SectionKey, Sign, SignedEntry};
        use rtdb_value::{position::TxId, unit_digest::UnitDigest};

        let memory = MemoryBudget::new(1 << 24);
        let table = TableRef::new("app", "rows");
        let at = Timestamp(10);
        let put = |id, unit: &[u8]| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: u64::from(id) }),
            origin: None, entity_key: None, commit_position: 0, iid: Iid([id; 16]), system_from: at,
            valid_time: Interval::new(Timestamp(12), Timestamp(19)).unwrap(), recency: None,
            operation: StoredOperation::Put(StructFields::from([
                (rtdb_typed::model::UNITS.into(), Value::list(vec![Value::Binary(unit.to_vec())])),
            ])),
        };
        let closed = put(1, b"closed");
        let kept = put(2, b"kept");
        let rows = IndexBatch::copy_events(&[closed.clone(), kept.clone()], &StructFields::new(), &memory).unwrap();
        let live = LiveTable::new(table.clone(), TrieConfig::default())
            .append(&TableWrite::new(StructFields::new(), Some(rows)), at).unwrap();
        let signed = |event: &StoredEvent, sign| SignedEntry {
            key: event.iid.0.to_vec(), version: VersionId {
                iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
            },
            at: 1, time: event.system_from.0, sign, payload: vec![1], summary: Default::default(),
        };
        let entries = [signed(&closed, Sign::Plus), signed(&closed, Sign::Minus), signed(&kept, Sign::Plus)];
        let section = crate::index::HeadSection::default().applied(&entries);
        let index = SectionKey { table: table.clone(), identity: [8; 32], generation: 1 };
        let frozen = FrozenLive {
            flushed: None, hi: TransactionKey { tx_id: TxId(1), system_time: at },
            tables: [(table.clone(), Arc::new(live))].into_iter().collect(),
            sections: [(index.clone(), section)].into_iter().collect(),
            batches: BTreeMap::new(),
        };
        let mut masks = LineageErasures::default();
        masks.close_units([UnitDigest::of(b"closed").0], Timestamp(40));

        assert!(masks.table(&table).is_none());
        let masked = frozen.masking_erased(&masks, &memory).unwrap();
        let events: BTreeMap<_, _> = masked.tables.get(&table).unwrap().ordered_events().unwrap().into_iter()
            .map(|row| (row.header.iid, row.source.event().unwrap())).collect();
        assert_eq!(events[&closed.iid], StoredEvent { operation: StoredOperation::Redacted, ..closed });
        assert_eq!(events[&kept.iid], kept);
        assert_eq!(masked.sections.get(&index).unwrap().section().entries(), &[signed(&kept, Sign::Plus)]);
    }

    fn test_iid(table: &TableRef, id: &EntityId) -> Iid { rtdb_keys::memory::lineage_keys().table(table).of(id) }

    #[test]
    fn a_staged_index_cannot_publish_or_activate_over_an_uncovered_live_prefix() {
        use rtdb_index::section::SectionKey;
        use rtdb_value::position::TxId;

        let memory = MemoryBudget::new(32 << 20);
        let config = TrieConfig::default();
        let table = TableRef::new("app", "rows");
        let section = SectionKey { table: table.clone(), identity: [7; 32], generation: 1 };
        let tx = |at| TransactionKey { tx_id: TxId(at), system_time: Timestamp(at) };
        let write = |at, previous: Option<i64>, indexed| {
            let event = StoredEvent {
                position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
                origin: None,
                entity_key: None,
                iid: test_iid(&table, &EntityId::Integer(at)),
                system_from: Timestamp(at),
                commit_position: 0,
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(at))])),
                recency: None,
            };
            let rows = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
            let table_write = TableWrite::new(StructFields::new(), Some(rows));
            let staged = StagedWrite::new(tx(at), previous.map(tx), BTreeMap::from([(table.clone(), table_write)])).unwrap();
            if indexed { staged.with_index(BTreeMap::from([(section.clone(), Vec::new())])) } else { staged }
        };
        let empty = LiveIndex::new(None, config);
        let snapshot = crate::snapshot::Snapshot::new(
            Arc::default(), Arc::default(), Arc::new(empty.clone()), rtdb_keys::memory::lineage_keys(),
        );
        let uncovered = snapshot.with_staged(&[Arc::new(write(1, None, false)), Arc::new(write(2, Some(1), true))]).unwrap();
        assert!(!crate::index::covered(&uncovered, &section));
        assert_eq!(uncovered.index_overlays(&section).map(|entries| entries.is_some()).collect::<Vec<_>>(), [false, true]);
        assert_eq!(crate::index::section_coverage(&uncovered, &section, 2).missing, 1);
        let covered = snapshot.with_staged(&[Arc::new(write(1, None, true))]).unwrap();
        assert!(crate::index::covered(&covered, &section));
        assert_eq!(crate::index::section_coverage(&covered, &section, 1).counts(),
            rtdb_index::lifecycle::SectionCoverage { held: 0, missing: 0, owners: 1 });

        let live = empty.apply(&write(1, None, false)).unwrap();
        let renewed = SectionKey { generation: 2, ..section.clone() };
        assert!(live.covers_sections(&renewed));
        assert_eq!(live.section_coverage(&section, 0), (0, 0));
        assert_eq!(live.sections_at(&section, 0).count(), 0);
        assert_eq!(live.section_coverage(&section, 1), (0, 1));
        assert!(matches!(live.sections_at(&section, 1).next(), Some(crate::index::LiveSectionRead::Missing(_))));
        assert_eq!(live.section_coverage(&renewed, 1), (0, 0));
        assert_eq!(live.sections_at(&renewed, 1).count(), 0);
        let live = live.apply(&write(2, Some(1), true)).unwrap().seal();
        assert_eq!(live.freeze(tx(2)).unwrap().sections(&table).count(), 0);
        assert!(!live.covers_sections(&section));
        assert_eq!(live.head_sections(&section).count(), 1);

        let live = live.apply(&write(3, Some(2), true)).unwrap();
        assert!(!live.covers_sections(&section));
        let live = live.absorb(tx(2)).unwrap();
        assert!(live.covers_sections(&section));
        assert_eq!(live.section_coverage(&section, 3), (1, 0));
        assert!(matches!(live.sections_at(&section, 3).next(), Some(crate::index::LiveSectionRead::Held(_))));
        assert_eq!(live.head_sections(&section).count(), 1);
        let live = live.apply(&write(4, Some(3), false)).unwrap();
        let live = live.apply(&write(5, Some(4), true)).unwrap();
        assert!(!live.covers_sections(&section));
        assert_eq!(live.head_sections(&section).count(), 1);
        assert_eq!(live.freeze(tx(5)).unwrap().sections(&table).count(), 0);
    }

    #[test]
    fn block_pages_preserve_order_and_layout_across_live_batches() {
        let memory = MemoryBudget::new(32 << 20);
        for recency in [false, true] {
            let table = TableRef::new("public", "docs");
            let rows = |start, time, text| (start..start + 2).map(|id| {
                let id = EntityId::Integer(id);
                StoredEvent {
                    position: None,
                    origin: Some(rtdb_value::time::EventOrigin([time as u8; 32])),
                    commit_position: 0,
                    entity_key: None,
                    iid: test_iid(&table, &id),
                    system_from: Timestamp(time),
                    valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([
                        ("_id".into(), id.as_value()),
                        ("value".into(), if text { Value::Utf8(time.to_string()) } else { Value::I64(time) }),
                    ])),
                    recency: recency.then_some(Timestamp(time * 100)),
                }
            }).enumerate().map(|(offset, mut event)| {
                event.position = Some(EventPosition { transaction: rtdb_value::position::TxId(time), ordinal: offset as u64 });
                event
            }).collect::<Vec<_>>();
            let first = rows(0, 1, false);
            for layout_changes in [false, true] {
                let second = rows(2, 2, layout_changes);
                let write = |events: &[StoredEvent]| TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(events, &StructFields::new(), &memory).unwrap()));
                let live = LiveTable::new(table.clone(), TrieConfig::default())
                    .append(&write(&first), Timestamp(1)).unwrap()
                    .append(&write(&second), Timestamp(2)).unwrap();
                let pages = live.block_pages(&memory).unwrap();
                assert_eq!(pages.sources.is_some(), !layout_changes && !recency);
                let actual = pages.copy(&[3, 0, 2]).unwrap();
                let selected = vec![second[1].clone(), first[0].clone(), second[0].clone()];
                let expected = IndexBatch::copy_events_with_put_schema(&selected, live.column_types(), &memory).unwrap();
                assert_eq!(&pages.schema, expected.arrow().schema_ref());
                assert_eq!(actual.as_record_batch(), expected.arrow());
                if layout_changes {
                    assert!(pages.copy_relayout(&[3, 0, 2]).unwrap().is_some());
                }
                let bytes = |batch: &RecordBatch| rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(batch)).unwrap();
                assert_eq!(bytes(actual.as_record_batch()), bytes(expected.arrow()));
            }
        }
    }

    #[test]
    fn block_relayout_remaps_redaction_tags_without_reordering_nested_values() {
        let memory = MemoryBudget::new(16 << 20);
        let table = TableRef::new("public", "docs");
        let doc = Value::Struct(StructFields::from([("v".into(), Value::list(vec![
            Value::I64(42), Value::Utf8("text".into()), Value::Null,
        ]))]));
        let fields = StructFields::from([("nested".into(), doc.logical_type().maybe())]);
        let operations = [
            StoredOperation::Put(StructFields::from([("nested".into(), doc)])),
            StoredOperation::Delete,
            StoredOperation::Erase,
            StoredOperation::Put(StructFields::new()),
            StoredOperation::Redacted,
        ];
        let events: Vec<_> = operations.into_iter().enumerate().map(|(index, operation)| StoredEvent {
            position: Some(EventPosition { transaction: rtdb_value::position::TxId(1), ordinal: index as u64 }),
            origin: None,
            entity_key: None,
            iid: Iid([index as u8; 16]),
            system_from: Timestamp(1),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation,
            recency: None,
        }).collect();
        let (redacted, ordinary) = events.split_last().unwrap();
        let ordinary = IndexBatch::copy_events_with_put_schema(ordinary, &fields, &memory).unwrap();
        let redacted = rtdb_format::batch::copy_compaction_batch(
            std::slice::from_ref(redacted), None, None, false, true, None, &memory,
        ).unwrap();
        let redaction_tag = |schema: &arrow_schema::Schema| {
            let DataType::Union(arms, _) = schema.field_with_name("op").unwrap().data_type() else { unreachable!() };
            arms.iter().find(|(_, field)| field.name() == "redacted").unwrap().0
        };
        assert_eq!(redaction_tag(redacted.schema()), 2);
        let redacted = IndexBatch::from_funded(redacted, &memory).unwrap();
        let table = LiveTable::new(table, TrieConfig::default())
            .append(&TableWrite::new(fields.clone(), Some(ordinary)), Timestamp(1)).unwrap()
            .append(&TableWrite::new(fields, Some(redacted)), Timestamp(1)).unwrap();
        let pages = table.block_pages(&memory).unwrap();
        assert!(pages.sources.is_none());
        assert_eq!(redaction_tag(pages.schema()), 3);
        let order = [3, 4, 1, 0, 2];
        let output = pages.copy_relayout(&order).unwrap().unwrap();
        let expected: Vec<_> = order.into_iter().map(|row| events[row as usize].clone()).collect();
        let expected = rtdb_format::batch::copy_compaction_batch(
            &expected, Some(table.column_types().clone()), None, false, true, None, &memory,
        ).unwrap();
        let bytes = |batch: &RecordBatch| rtdb_format::ipc::write_file(batch.schema_ref(), std::slice::from_ref(batch)).unwrap();
        assert_eq!(bytes(output.as_record_batch()), bytes(expected.as_record_batch()));
    }


    #[test]
    fn evolving_live_layouts_flush_with_column_bounded_scratch() {
        let source = MemoryBudget::new(128 << 20);
        let table = TableRef::new("public", "docs");
        let make_event = |id, value| {
            let mut document = StructFields::from([("_id".into(), Value::I64(id)), ("value".into(), value)]);
            for column in 0..6 { document.insert(format!("payload_{column}"), Value::Binary(vec![id as u8; 1 << 17])); }
            StoredEvent { position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: test_iid(&table, &EntityId::Integer(id)), system_from: Timestamp(id), valid_time: Interval::ALL,
                operation: StoredOperation::Put(document), recency: None,
            }
        };
        let events = vec![make_event(2, Value::I64(2)), make_event(1, Value::Utf8("one".into()))];
        let mut live = LiveTable::new(table, TrieConfig::default());
        for event in events.iter().rev() {
            let batch = IndexBatch::copy_events(std::slice::from_ref(event), &StructFields::new(), &source).unwrap();
            live = live.append(&TableWrite::new(StructFields::new(), Some(batch)), event.system_from).unwrap();
        }
        let expected = IndexBatch::copy_events_with_put_schema(&events, live.column_types(), &source).unwrap();
        let output = MemoryBudget::new(4 << 20);
        assert!(IndexBatch::copy_events_with_put_schema(&events, live.column_types(), &output).is_err());

        let pages = live.block_pages(&output).unwrap();
        assert!(pages.sources.is_none());
        let result = pages.copy(&[1, 0]).unwrap();
        assert_eq!(result.as_record_batch(), expected.arrow());
        drop(result);
        drop(pages);
        assert_eq!(output.used_bytes(), 0);
    }
}
