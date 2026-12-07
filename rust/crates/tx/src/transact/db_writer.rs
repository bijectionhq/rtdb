//! The resolver's one seam onto the bounded writer (`dev/doc/bounded-writer-cutover.md` §2.5–2.7).
//!
//! A decision reads only a prefetched [`ReadSet`] and the writer's bounded [`FoldMeta`], and
//! writes only a [`TransactionBuffer`]. Everything here is synchronous and deterministic: a
//! read the set does not hold is recorded as a miss, the decision fails with
//! [`need_reads`], and [`super::TransactState::resolve`] reports the misses as
//! [`super::Resolved::NeedReads`] for the writer to prefetch and re-run.

use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::census;
use std::{cell::RefCell, collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
pub(crate) use rtdb_fold_persisted::meta::{FoldMeta, FoldMetaEffect};
use rtdb_fold_persisted::meta::{FoldMetaView, CountRange, CountedGroup, GROUP_COUNT_COLUMNS, GroupCount, IndexDefinition, group_counts_table};
pub use rtdb_fold_persisted::head::HeadState;
pub(crate) use rtdb_log::applied_cut::Cut;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::live::StagedWrite;
use rtdb_fold_persisted::table_catalog::TableCatalog;
use rtdb_fold_core::erase_mask::LineageErasures;
use rtdb_fold_persisted::meta::store_rows::{StoreReads, store_key_iid, store_keys_table, store_table};
use rtdb_fold_persisted::store::StoreView;
use rtdb_fold_persisted::store::sizes::{SIZE_COLUMNS, SizeBalance, SizeBucket, store_sizes_table};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
use rtdb_fold_persisted::persisted::CountRange as CountKey;
use rtdb_fold_core::temporal::time_map::{RECEIPT_BODY, RECEIPT_KEY, RECEIPT_NAMESPACE, anchored_receipt_id, receipt_anchor, receipts_columns};
use rtdb_fold_core::temporal::time_map::receipts_table;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, Iid, PLACEMENT_LOCALITY, Place, TableRef}, time::Interval, ordered::StructFields, timestamp::Timestamp, coord::Cut as Basis, position::{TransactionKey, TxId}, value::Value},
    rtdb_keys::lineage::LineageKeys,
    rtdb_budget::memory::MemoryBudget,
    rtdb_format::protected_row::WRITTEN_BASIS_COLUMN,
};

use rtdb_format::{protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN}, CUSTODY_GROUP_COLUMN};

pub(crate) const NEED_READS: &str = "rtdb.tx/need-reads";

pub(crate) fn need_reads() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, NEED_READS, "The decision reads beyond its prefetched read set")
}

pub(crate) fn head_cut(head: &HeadState) -> Cut { head.cut() }

pub(crate) fn tx_key(cut: Cut) -> Result<TransactionKey> {
    let position = i64::try_from(cut.basis.position())
        .map_err(|_| Anomaly::fault("rtdb/transaction-order", "The log position does not fit a transaction id"))?;
    Ok(TransactionKey { tx_id: TxId(position), system_time: cut.system_time })
}

/// The `[lo, hi)` key range covering every entity of a table; an empty `hi` is unbounded.
pub(crate) fn whole_table(table: &TableRef) -> ReadKey {
    ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }
}

/// The read of one entity of `table`, in the database `lineage_keys` keys.
pub(crate) fn point(lineage_keys: &LineageKeys, table: &TableRef, id: &EntityId) -> ReadKey {
    ReadKey::Point { table: table.clone(), iid: lineage_keys.table(table).of(id) }
}

pub(crate) fn store_point(lineage_keys: &LineageKeys, key: &[u8]) -> ReadKey {
    point(lineage_keys, &store_table(), &EntityId::Binary(key.to_vec()))
}

/// The read a count constraint over `index` makes, evaluated at `at`.
pub(crate) fn count_key(range: &CountRange, index: &IndexDefinition, at: Timestamp) -> ReadKey {
    let range_key = if index.is_compound() {
        CountKey::Present { columns: index.columns().map(str::to_owned).collect(), valid_at: Some(at) }
    } else {
        CountKey::Keys { column: index.column.clone(), lower: range.lower.clone(), upper: range.upper.clone(), valid_at: Some(at) }
    };
    ReadKey::Count { table: range.table.clone(), range: range_key }
}

/// One version of an entity, as the resolver judges it. Expiry is already two intervals and the
/// written basis is a column, so a version is exactly what the live index and the files hold.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Version {
    pub(crate) system_from: Timestamp,
    pub(crate) valid: Interval,
    /// `None` for a delete; a redacted put also reads as absent.
    pub(crate) cells: Option<StructFields<Value>>,
}

impl Version {
    fn from_event(event: &StoredEvent) -> Option<Self> {
        let cells = match &event.operation {
            StoredOperation::Put(cells) => Some(cells.clone()),
            StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => return None,
        };
        Some(Self { system_from: event.system_from, valid: event.valid_time, cells })
    }

    pub(crate) fn written(&self) -> Option<Basis> {
        match self.cells.as_ref()?.get(WRITTEN_BASIS_COLUMN)? {
            Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
            _ => None,
        }
    }

    /// The application cells, without the columns the resolver writes for itself.
    pub(crate) fn clear_cells(&self) -> Option<StructFields<Value>> {
        let mut cells = self.cells.clone()?;
        for column in [WRITTEN_BASIS_COLUMN, CUSTODY_GROUP_COLUMN, CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN] {
            cells.remove(column);
        }
        Some(cells)
    }
}

/// Newest first, stopping at the newest erase: nothing before it survives.
fn versions(events: &[StoredEvent]) -> Vec<Version> {
    events.iter().map_while(Version::from_event).collect()
}

fn is_erase_after(event: &StoredEvent, at: Timestamp) -> bool {
    matches!(event.operation, StoredOperation::Erase) && event.system_from > at
}

/// The version visible at valid time `at` in a newest-first history.
pub(crate) fn visible(history: &[Version], at: Timestamp) -> Option<&Version> {
    history.iter().find(|version| version.valid.contains(at)).filter(|version| version.cells.is_some())
}

/// What a decision's write of a placed row does there, which decides whether it may key the row at a second place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlacedWrite {
    Put,
    Delete,
    /// A read, an erase, or any other write.
    Other,
}

/// Where a decision keyed one placed row.
struct PlacedRow {
    /// The place the row lies at as the decision stands.
    iid: Iid,
    /// Whether the decision's last write at `iid` deleted the row there.
    deleted: bool,
    /// The place the decision moved the row from, which it deleted the row at.
    vacated: Option<Iid>,
}

/// A decision's reads: the prefetched set, and every key it asked for that the set lacks. The
/// set faults `rtdb/read-set-miss` on a key it never fetched, so each lookup checks first.
pub(crate) struct Reads<'a> {
    set: &'a ReadSet,
    lineage_keys: LineageKeys,
    /// The head's table catalog, whose placement classes say where an entity's row is keyed.
    catalog: Arc<TableCatalog>,
    /// Where the decision keyed each placed row from its locality value, by table and `_id`.
    placed: RefCell<BTreeMap<(TableRef, EntityId), PlacedRow>>,
    misses: RefCell<BTreeSet<ReadKey>>,
}

impl<'a> Reads<'a> {
    /// `head` is the head `set` was prefetched for, whose database keys every point read.
    pub(crate) fn new(set: &'a ReadSet, head: &HeadState) -> Self {
        Self {
            set, lineage_keys: head.snapshot.lineage_keys().clone(), catalog: Arc::clone(head.snapshot.shared_table_catalog()),
            placed: RefCell::default(), misses: RefCell::default(),
        }
    }

    /// Records that the decision keys `id`'s row of placed `table` at `iid` for a read or a write other than a put or a
    /// delete: see [`Self::note_keyed`].
    pub(crate) fn note_placed(&self, table: &TableRef, id: &EntityId, iid: Iid) -> Result<()> {
        self.note_keyed(table, id, iid, PlacedWrite::Other)
    }

    /// Records that the decision keys `id`'s row of placed `table` at `iid` for `write`. One decision writes one `_id` of
    /// a table at one place, except as a move (SHARD-v1 §7): a put at a second place after the decision's last write
    /// at the first deleted the row there, which deletes it at its old place and puts it at its new one. Refuses
    /// [`PLACEMENT_LOCALITY`] any other second iid, and a third.
    pub(crate) fn note_keyed(&self, table: &TableRef, id: &EntityId, iid: Iid, write: PlacedWrite) -> Result<()> {
        let mut placed = self.placed.borrow_mut();
        let Some(row) = placed.get_mut(&(table.clone(), id.clone())) else {
            placed.insert((table.clone(), id.clone()), PlacedRow { iid, deleted: write == PlacedWrite::Delete, vacated: None });
            return Ok(());
        };
        if row.iid == iid {
            match write {
                PlacedWrite::Put => row.deleted = false,
                PlacedWrite::Delete => row.deleted = true,
                PlacedWrite::Other => {}
            }
            return Ok(());
        }
        if write == PlacedWrite::Put && row.deleted && row.vacated.is_none() {
            *row = PlacedRow { iid, deleted: false, vacated: Some(row.iid) };
            return Ok(());
        }
        Err(Anomaly::incorrect(PLACEMENT_LOCALITY, format!(
            "One transaction writes one _id of {table} at two locality values, except as a move: a delete at the old one, then a put at the new one")))
    }

    /// The iid the decision keyed `id`'s row of placed `table` at, if it keyed it: after a move, its new place's.
    pub(crate) fn placed_iid(&self, table: &TableRef, id: &EntityId) -> Option<Iid> {
        self.placed.borrow().get(&(table.clone(), id.clone())).map(|row| row.iid)
    }

    /// The iid `id`'s row of placed `table` was deleted at where the decision moved it to another place.
    pub(crate) fn vacated_iid(&self, table: &TableRef, id: &EntityId) -> Option<Iid> {
        self.placed.borrow().get(&(table.clone(), id.clone())).and_then(|row| row.vacated)
    }

    /// The iid `id`'s row of `table` is read under: the one the decision keyed it at, else its iid at `Home`, or at
    /// the place `_id` gives a table placed by id. Refuses [`PLACEMENT_LOCALITY`] for another placed table's row the
    /// decision has not keyed, whose locality value it does not know.
    pub(crate) fn entity_iid(&self, table: &TableRef, id: &EntityId) -> Result<Iid> {
        if let Some(iid) = self.placed_iid(table, id) { return Ok(iid); }
        rtdb_fold_persisted::live::row_iid(&self.lineage_keys, table, self.catalog.placement(table), id, None)
    }

    fn held(&self, key: ReadKey) -> Result<()> {
        if self.set.contains(&key) { return Ok(()); }
        self.misses.borrow_mut().insert(key);
        Err(need_reads())
    }

    pub(crate) fn misses(&self) -> BTreeSet<ReadKey> { self.misses.borrow().clone() }

    /// The ordered store at `cut`, read through this decision's set.
    pub(crate) fn store<'m>(&'m self, meta: &'m FoldMeta, cut: Cut) -> StoreView<'m> { StoreView::new(self, meta, cut, &self.lineage_keys) }

    /// Every version of one entity, newest first.
    pub(crate) fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> {
        self.history_iid(table, self.entity_iid(table, id)?)
    }

    pub(crate) fn history_iid(&self, table: &TableRef, iid: Iid) -> Result<Vec<Version>> {
        Ok(versions(StoreReads::point(self, table, iid)?))
    }

    /// [`Self::history`] without the versions `erasures` hide, each judged by its system time and event ordinal.
    pub(crate) fn unmasked_history(&self, table: &TableRef, id: &EntityId, erasures: &LineageErasures) -> Result<Vec<Version>> {
        let events = StoreReads::point(self, table, self.entity_iid(table, id)?)?;
        Ok(events.iter()
            .filter(|event| matches!(event.operation, StoredOperation::Erase)
                || !erasures.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time))
            .map_while(Version::from_event).collect())
    }

    /// Every entity of a table with its iid and versions, newest first.
    pub(crate) fn table_iids(&self, table: &TableRef) -> Result<Vec<(Iid, Vec<Version>)>> {
        let entries = StoreReads::range(self, table, &[], &[])?;
        let mut entities = Vec::with_capacity(entries.len());
        for (_, events) in entries.iter() {
            let Some(iid) = events.first().map(|event| event.iid) else { continue; };
            entities.push((iid, versions(events)));
        }
        Ok(entities)
    }

    /// Every entity of a table with its versions, newest first. A whole-table predicate's
    /// cost is this read, bounded by the request's admission.
    pub(crate) fn table(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        let entries = StoreReads::range(self, table, &[], &[])?;
        let mut entities = Vec::with_capacity(entries.len());
        for (_, events) in entries.iter() {
            let id = events.iter().find_map(|event| match &event.operation {
                StoredOperation::Put(cells) => cells.get("_id").map(Value::owned_entity_id),
                _ => None,
            });
            if let Some(id) = id { entities.push((id?, versions(events))); }
        }
        Ok(entities)
    }

    /// Whether an erase of `iid` committed after `at`. [`Self::history`] stops at an erase, so
    /// a claim over erased history asks this instead.
    pub(crate) fn erased_after(&self, table: &TableRef, iid: Iid, at: Timestamp) -> Result<bool> {
        Ok(StoreReads::point(self, table, iid)?.iter().any(|event| is_erase_after(event, at)))
    }

    pub(crate) fn table_erased_after(&self, table: &TableRef, at: Timestamp) -> Result<bool> {
        Ok(StoreReads::range(self, table, &[], &[])?.iter().flat_map(|(_, events)| events).any(|event| is_erase_after(event, at)))
    }

    pub(crate) fn count(&self, key: ReadKey) -> Result<u64> {
        self.held(key.clone())?;
        self.set.count(&key).ok_or_else(need_reads)
    }

    /// The encoded receipt under `(namespace, key)` at `Home`, if one was ever recorded.
    pub(crate) fn receipt(&self, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.receipt_at(Place::Home, namespace, key)
    }

    /// The encoded receipt under `(namespace, key)` at `anchor`, if one was ever recorded.
    pub(crate) fn receipt_at(&self, anchor: Place, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.held(ReadKey::Receipt { anchor, namespace, key: key.to_vec() })?;
        let Some(cells) = self.set.receipt(anchor, namespace.as_ref(), key)? else { return Ok(None); };
        match cells.get(RECEIPT_BODY) {
            Some(Value::Binary(body)) => Ok(Some(body.clone())),
            _ => Err(Anomaly::fault("rtdb/receipt-decoding", "A receipt row has no encoded body")),
        }
    }

    /// The system time of the last batch at or below `position`, from `rtdb$batches` or the live tail.
    pub(crate) fn batch_time(&self, position: u64) -> Result<Option<Timestamp>> {
        self.held(ReadKey::BatchTime { pos: position })?;
        self.set.batch_time(position)
    }
}

impl StoreReads for Reads<'_> {
    fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.held(ReadKey::Point { table: table.clone(), iid })?;
        self.set.point(table, iid)
    }

    fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.held(ReadKey::Range { table: table.clone(), lo: lo.to_vec(), hi: hi.to_vec() })?;
        self.set.range(table, lo, hi)
    }
}

/// One effect of a resolved transaction, as the record carries it. Replaying the list onto a
/// [`TransactionBuffer`] and [`FoldMeta`] reproduces the leader's staged write exactly.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Effect {
    Put { table: TableRef, valid: Interval, cells: StructFields<Value> },
    Delete { table: TableRef, id: EntityId, valid: Interval },
    Erase { table: TableRef, id: EntityId },
    Meta(FoldMetaEffect),
    /// A store append's raw clock sample, folded ahead of its rows.
    StoreReading(Timestamp),
    /// A store key that became live, nominated in the order-preserving key index.
    StoreKey(Vec<u8>),
    /// A bucket's byte balance after the record's store writes, written as its row of `store.sizes`.
    StoreSize { bucket: SizeBucket, balance: SizeBalance },
    /// A grouped constraint's group count after the record's writes, written as its row of `store.group_counts`.
    CountGroup { group: CountedGroup, count: GroupCount },
    EraseIid { table: TableRef, iid: Iid },
    /// An erase that removes no row here and owes a ledger entry naming `table` for the databases forked from this one.
    EraseScope { table: TableRef },
    /// Fixes `table`'s placement class, which the record's later puts key their rows by (SHARD-v1 §7).
    Place { table: TableRef, placement: rtdb_value::id::PlacementClass },
    /// Deletes `id`'s row of a table placed by a column other than `_id` over `valid`, at `iid`: the iid its locality
    /// value keys it at, which `id` alone does not give (SHARD-v1 §7).
    DeletePlaced { table: TableRef, id: EntityId, iid: Iid, valid: Interval },
    /// Recomputes census secondary-index bytes for surviving pre-existing rows of `table` after an index declaration or drop.
    CensusIndex { table: TableRef, rows: Vec<(Iid, Vec<(Interval, u64)>)> },
}

impl Effect {
    pub(crate) fn row_key(&self) -> Option<(&TableRef, EntityId)> {
        match self {
            Self::Put { table, cells, .. } => Some((table, cells.get("_id")?.owned_entity_id().ok()?)),
            Self::Delete { table, id, .. } | Self::Erase { table, id } | Self::DeletePlaced { table, id, .. } => Some((table, id.clone())),
            Self::EraseIid { .. } | Self::EraseScope { .. } | Self::Meta(_) | Self::StoreReading(_) | Self::StoreKey(_)
            | Self::StoreSize { .. } | Self::CountGroup { .. } | Self::Place { .. } | Self::CensusIndex { .. } => None,
        }
    }

    /// The ordered-store key this effect puts, deletes or erases.
    pub fn store_key(&self) -> Option<&[u8]> {
        let (table, key) = match self {
            Self::Put { table, cells, .. } => (table, match cells.get("_id")? {
                Value::Binary(key) => key.as_slice(),
                _ => return None,
            }),
            Self::Delete { table, id: EntityId::Binary(key), .. } | Self::Erase { table, id: EntityId::Binary(key) } => (table, key.as_slice()),
            _ => return None,
        };
        (*table == store_table()).then_some(key)
    }

    pub(crate) fn is_erase(&self) -> bool { matches!(self, Self::Erase { .. } | Self::EraseIid { .. } | Self::EraseScope { .. }) }

    /// The table a row or definition this effect writes lives in.
    fn written_table(&self) -> Option<&TableRef> {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } | Self::Erase { table, .. } | Self::EraseIid { table, .. }
            | Self::DeletePlaced { table, .. } => Some(table),
            Self::Meta(FoldMetaEffect::Define { table, .. }) | Self::Place { table, .. } => Some(table),
            Self::EraseScope { .. } | Self::Meta(_) | Self::StoreReading(_) | Self::StoreKey(_) | Self::StoreSize { .. }
            | Self::CountGroup { .. } | Self::CensusIndex { .. } => None,
        }
    }

    /// Whether it is fold state its record's row writes moved, rather than a change of its own.
    pub(crate) fn is_tally(&self) -> bool {
        matches!(self, Self::StoreSize { .. } | Self::CountGroup { .. } | Self::StoreKey(_) | Self::CensusIndex { .. })
    }
}

/// The staged write of one record and the metadata after it.
pub(crate) struct Staged {
    pub(crate) write: Arc<StagedWrite>,
    pub(crate) meta: Arc<FoldMeta>,
}

/// Stages `effects` and the receipt row at `cut` over `base`. Both the leader's resolve and a
/// follower's apply call this, so they cannot disagree about what a record writes.
///
/// Fold metadata names the rows an effect names by their table's oid. A table the record writes for the first time
/// takes its oid from the whole staged write, the system tables staging adds included, so such a record is staged
/// over an estimate first and again over the oids its write gives when the estimate missed.
pub(crate) fn stage(
    base: &HeadState, cut: Cut, commit_ts: Timestamp, effects: &[Effect], receipt: Option<ReceiptRow>, memory: &Arc<MemoryBudget>, adapter_frame: Option<&[u8]>,
) -> Result<Staged> {
    let catalog = base.snapshot.table_catalog();
    let addressed: BTreeSet<&TableRef> = effects.iter().filter_map(|effect| match effect {
        Effect::Meta(change) => change.addressed_table(),
        _ => None,
    }).collect();
    let renewed = renewed_tables(&base.meta, effects);
    if renewed.is_empty() && addressed.iter().all(|table| catalog.entry(table).is_some()) {
        return stage_over(base, catalog, cut, commit_ts, effects, receipt, memory, adapter_frame);
    }
    let oids = |catalog: &TableCatalog| addressed.iter().map(|table| catalog.entry(table).map(|entry| entry.oid)).collect::<Vec<_>>();
    let estimate = catalog.with_renewed_oids(&renewed)?
        .with_entries_for(effects.iter().filter_map(Effect::written_table).chain(addressed.iter().copied()).cloned())?;
    let staged = stage_over(base, &estimate, cut, commit_ts, effects, receipt.clone(), memory, adapter_frame)?;
    let written = staged.write.register_tables(catalog)?;
    if oids(&estimate) == oids(&written) { return Ok(staged); }
    let restaged = stage_over(base, &written, cut, commit_ts, effects, receipt, memory, adapter_frame)?;
    if oids(&restaged.write.register_tables(catalog)?) != oids(&written) {
        return Err(Anomaly::fault("rtdb.tx/unstable-oids", "Restaging a record changed the tables its write registers"));
    }
    Ok(restaged)
}

#[allow(clippy::too_many_arguments)]
fn stage_over(
    base: &HeadState, catalog: &TableCatalog, cut: Cut, commit_ts: Timestamp, effects: &[Effect], receipt: Option<ReceiptRow>, memory: &Arc<MemoryBudget>, adapter_frame: Option<&[u8]>,
) -> Result<Staged> {
    let adapter_batch = adapter_frame.is_some();
    let addresses = rtdb_fold_persisted::meta::Addresses::new(catalog, base.snapshot.lineage_keys());
    let mut buffer = TransactionBuffer::new(base.snapshot.clone(), tx_key(cut)?, Arc::clone(memory))?;
    let before = &*base.meta;
    let mut meta = before.advance_at(cut, commit_ts)?;
    let mut system = super::system_tables::Changes::default();
    let mut labels = Vec::new();
    let mut keys_declared = false;
    let (mut sizes_declared, mut counts_declared) = (false, false);
    let mut reindexed = Vec::new();
    for effect in effects {
        match effect {
            // A marker row is addressed by its receipt IID, which `_id` alone would not derive.
            Effect::Put { table, cells, .. } if *table == receipts_table() => ReceiptRow::from_cells(cells)?.append(cut, &mut buffer)?,
            Effect::Put { table, valid, cells } => {
                if let Some(label) = meta.table(table).and_then(|definition| definition.visibility.as_ref()?.label(cells)) {
                    labels.push(label.to_vec());
                }
                if adapter_batch || *table == store_table() {
                    buffer.put_byte_key(table.clone(), cells.clone(), *valid)?;
                } else {
                    buffer.put(table.clone(), cells.clone(), *valid)?;
                }
            }
            Effect::Delete { table, id, valid } => buffer.delete(table.clone(), id, *valid)?,
            Effect::DeletePlaced { table, iid, valid, .. } => buffer.delete_iid(table, *iid, *valid)?,
            Effect::Erase { table, id } => {
                buffer.erase(table.clone(), id)?;
                meta = meta.record_erase()?;
            }
            Effect::EraseIid { table, iid } => {
                buffer.erase_iid(table, *iid)?;
                meta = meta.record_erase()?;
            }
            Effect::EraseScope { .. } => meta = meta.record_erase()?,
            Effect::StoreReading(reading) => meta = meta.record_store_reading(*reading)?,
            Effect::StoreKey(key) => {
                let table = store_keys_table();
                if !std::mem::replace(&mut keys_declared, true) { buffer.declare_table(table.clone(), ["_id".to_owned()])?; }
                let iid = store_key_iid(&buffer.iids(&store_table()), key);
                buffer.append(table, StoredEvent {
                    position: None, origin: None, entity_key: None, iid, system_from: cut.system_time,
                    commit_position: 0, valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(key.clone()))])), recency: None,
                })?;
            }
            Effect::StoreSize { bucket, balance } => {
                let table = store_sizes_table();
                if !std::mem::replace(&mut sizes_declared, true) { buffer.declare_table(table.clone(), SIZE_COLUMNS.map(str::to_owned))?; }
                if balance.is_empty() { buffer.delete(table, &bucket.id(), Interval::ALL)?; } else { buffer.put_byte_key(table, balance.cells(bucket)?, Interval::ALL)?; }
            }
            Effect::CountGroup { group, count } => {
                let table = group_counts_table();
                if !std::mem::replace(&mut counts_declared, true) { buffer.declare_table(table.clone(), GROUP_COUNT_COLUMNS.map(str::to_owned))?; }
                if count.is_empty() { buffer.delete(table, &group.id(), Interval::ALL)?; } else { buffer.put_byte_key(table, count.cells(group), Interval::ALL)?; }
            }
            Effect::Place { table, placement } => {
                buffer.declare_table(table.clone(), std::iter::empty::<String>())?;
                buffer.declare_placement(table.clone(), placement.clone())?;
            }
            Effect::Meta(change) => {
                if let FoldMetaEffect::Define { table, definition } = change {
                    buffer.declare_table(table.clone(), definition.schema.columns().into_keys())?;
                }
                system.observe(change);
                meta = meta.apply_above(change.clone(), base.catalog.fold().read_floor(), &addresses)?;
            }
            Effect::CensusIndex { table, rows } => reindexed.push((table, rows)),
        }
    }
    system.write(before, &meta, cut, &mut buffer)?;
    if let Some(frame_bytes) = adapter_frame {
        let frame = crate::adapter::SubmitFrame::decode(frame_bytes)?;
        if let crate::adapter::BatchOutcome::Writes { writes, row_deadlines, .. } = frame.outcome() {
            let mut last_write = BTreeMap::new();
            for (index, write) in writes.iter().enumerate() {
                last_write.insert(&write.key, index);
            }
            let deleted: Vec<_> = writes.iter().enumerate()
                .filter(|(index, write)| last_write.get(&write.key) == Some(index) && write.value.is_none())
                .map(|(_, write)| &write.key)
                .collect();
            let table = rtdb_fold_persisted::row_deadlines::row_deadlines_table();
            let has_table = base.catalog.tables().any(|existing| *existing == table)
                || base.snapshot.contains_table(&table);
            if !row_deadlines.is_empty() || (has_table && !deleted.is_empty()) {
                buffer.declare_table(table.clone(), rtdb_fold_persisted::row_deadlines::ROW_DEADLINE_COLUMNS.map(str::to_owned))?;
                let valid = Interval::new(cut.system_time, Timestamp::MAX)?;
                for edit in row_deadlines {
                    let row = rtdb_fold_persisted::row_deadlines::RowAddress {
                        table: edit.address.key.table.clone(),
                        row_key: edit.address.key.bytes.to_vec(),
                    };
                    match edit.armed {
                        Some(armed) => {
                            let cells = rtdb_fold_persisted::row_deadlines::row_deadline_armed_cells(&row, &edit.address.role, armed)?;
                            buffer.put_byte_key(table.clone(), cells, valid)?;
                        }
                        None => {
                            let id = rtdb_fold_persisted::row_deadlines::row_deadline_slot_id(&row, &edit.address.role)?;
                            buffer.delete(table.clone(), &id, valid)?;
                        }
                    }
                }
                for key in deleted {
                    let row = rtdb_fold_persisted::row_deadlines::RowAddress {
                        table: key.table.clone(),
                        row_key: key.bytes.to_vec(),
                    };
                    let cells = rtdb_fold_persisted::row_deadlines::row_deadline_cleared_cells(&row)?;
                    buffer.put_byte_key(table.clone(), cells, valid)?;
                }
            }
        }
    }
    if let Some(row) = receipt { row.append(cut, &mut buffer)?; }
    let renewed = renewed_tables(before, effects);
    let write = buffer.stage()?.with_labels(labels).with_renewed_tables(renewed.clone());
    let keys = base.snapshot.lineage_keys();
    for table in &renewed {
        meta.census_fold_mut().drop_table(census::table_id(keys, table))?;
    }
    for (table, rows) in reindexed {
        if !census::includes(table) || meta.table(table).is_some_and(|definition| definition.dropped) { continue; }
        let table_id = census::table_id(keys, table);
        let census = meta.census_fold_mut();
        for (iid, segments) in rows {
            census.update_index_bytes((table_id, *iid), cut.system_time, segments)?;
        }
    }
    for (table, written) in write.tables() {
        if !census::includes(table) { continue; }
        let table_id = census::table_id(keys, table);
        if meta.table(table).is_some_and(|definition| definition.dropped) {
            meta.census_fold_mut().drop_table(table_id)?;
        } else if let Some(batch) = written.batch() {
            let definition = meta.table(table).cloned();
            let census = meta.census_fold_mut();
            for row in 0..batch.len() {
                census.apply_event(table, definition.as_ref(), table_id, cut.system_time, batch.view().read_event(row)?)?;
            }
        }
    }
    for effect in effects {
        if let Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group }) = effect {
            meta.census_fold_mut().revoke_custody_group(*group)?;
        }
    }
    Ok(Staged { write: Arc::new(write), meta: Arc::new(meta) })
}

/// The tables `effects` redeclare after their drop, each of which takes a fresh oid, so that what named the dropped
/// table by its oid, a custody address or an erasure notice, names no table rather than the redeclared one.
fn renewed_tables(before: &FoldMeta, effects: &[Effect]) -> BTreeSet<TableRef> {
    effects.iter().filter_map(|effect| match effect {
        Effect::Meta(FoldMetaEffect::Define { table, definition })
            if !definition.dropped && before.definition(table, before.head().basis).is_some_and(|previous| previous.dropped) =>
                Some(table.clone()),
        _ => None,
    }).collect()
}

/// One `rtdb$receipts` row: its `_id` is `hash(namespace ‖ key)`, so a lookup is a point read. A row anchored at a
/// place has `place ‖ hash(namespace ‖ key)[..12]` as its `_id` and is keyed at that place (SHARD-v1 §11 F8).
#[derive(Clone)]
pub(crate) struct ReceiptRow {
    pub(crate) namespace: Option<[u8; 32]>,
    pub(crate) key: Vec<u8>,
    pub(crate) encoded: Vec<u8>,
    pub(crate) anchor: Place,
}

impl ReceiptRow {
    pub(crate) fn read_key(namespace: Option<[u8; 32]>, key: &[u8]) -> ReadKey {
        Self::read_key_at(Place::Home, namespace, key)
    }

    pub(crate) fn read_key_at(anchor: Place, namespace: Option<[u8; 32]>, key: &[u8]) -> ReadKey {
        ReadKey::Receipt { anchor, namespace, key: key.to_vec() }
    }

    pub(crate) fn id(&self) -> EntityId { anchored_receipt_id(self.anchor, self.namespace, &self.key) }

    fn from_cells(cells: &StructFields<Value>) -> Result<Self> {
        let invalid = || Anomaly::fault("rtdb.tx/receipt-row", "A receipt-row effect lacks its namespace, key or body");
        let namespace = match cells.get(RECEIPT_NAMESPACE) {
            Some(Value::FixedSizeBinary(bytes)) => Some(<[u8; 32]>::try_from(bytes.as_slice()).map_err(|_| invalid())?),
            Some(Value::Null) | None => None,
            Some(_) => return Err(invalid()),
        };
        let binary = |column| match cells.get(column) {
            Some(Value::Binary(bytes)) => Ok(bytes.clone()),
            _ => Err(invalid()),
        };
        let key = binary(RECEIPT_KEY)?;
        let anchor = match cells.get("_id") {
            Some(Value::Binary(id)) => receipt_anchor(&EntityId::Binary(id.clone()), namespace, &key),
            _ => None,
        }.ok_or_else(invalid)?;
        Ok(Self { namespace, key, encoded: binary(RECEIPT_BODY)?, anchor })
    }

    pub(crate) fn cells(self) -> StructFields<Value> {
        StructFields::from([
            ("_id".into(), self.id().as_value()),
            (RECEIPT_NAMESPACE.into(), self.namespace.map_or(Value::Null, |namespace| Value::FixedSizeBinary(namespace.to_vec()))),
            (RECEIPT_KEY.into(), Value::Binary(self.key)),
            (RECEIPT_BODY.into(), Value::Binary(self.encoded)),
        ])
    }

    /// `rtdb$receipts` was seeded with only `_id`, so every receipt write declares its columns.
    fn append(self, cut: Cut, buffer: &mut TransactionBuffer<Snapshot>) -> Result<()> {
        let table = receipts_table();
        let iid = buffer.iids(&table).at(self.anchor, &self.id());
        buffer.append(
            table.clone(),
            StoredEvent {
                position: None,
                origin: None,
                entity_key: None,
                iid,
                system_from: cut.system_time,
                commit_position: 0,
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(self.cells()),
                recency: None,
            },
        )?;
        buffer.declare_document_types(&table, receipts_columns().iter())
    }
}

pub(crate) use rtdb_fold_persisted::meta::index_key;
