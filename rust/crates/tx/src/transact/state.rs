//! `TransactState`: decisions over a [`HeadState`] and a prefetched [`ReadSet`]
//! (`dev/doc/bounded-writer-cutover.md` §2.7).

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::catalog::{CatalogEvent, OwedNotice, Taint};
use rtdb_fold_persisted::live::StagedWrite;
use rtdb_fold_persisted::sections::TextEraseCorrections;
use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::TimedCut as Cut, ordered::StructFields, value::Value};

use super::db_writer::{
    Effect, DbHead, HeadState, ReceiptKeys, ReceiptRow, Reads, RecordBody, RecordRowAddresses, RecordTextWrites, Staged,
    Version, head_cut, point, stage, visible, whole_table,
};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet, prefetch, read_admission};
use super::*;

/// The bytes the reads one applied record derives its index entries from may hold: the histories of the rows it writes
/// in typed tables, and the definition registry.
const INDEX_READ_BYTES: u64 = 64 << 20;

/// The outcome of one resolve round.
pub enum Resolved {
    /// Reply now: a replayed receipt, or a validation answered at the head. Nothing is written.
    Answered(Receipt),
    /// Non-terminal refusal when `witnessed_lo < not_before`: writes nothing and receipts nothing.
    NotYet { retry_after: std::time::Duration },
    /// Append the record; `StagedWrite` is what it adds to the live index once it publishes.
    Decided(PreparedAppend, Arc<StagedWrite>),
    /// The decision reads keys the read set lacks: prefetch them into the same admission and resolve again.
    NeedReads(BTreeSet<ReadKey>),
}

pub struct PreparedAppend {
    pub(super) position: u64,
    pub(super) record: TransactionRecord,
    /// The metadata once the record publishes.
    pub(super) meta: Arc<DbHead>,
    /// The owner sections of the record's metadata, as its staged write built them.
    pub(super) sections: super::MetadataSections,
    pub(super) cut: Cut,
    pub(super) escrow_bounds: BTreeSet<rtdb_log::head_annex::EscrowBound>,
}

impl PreparedAppend {
    pub fn position(&self) -> u64 { self.position }
    pub fn record(&self) -> &TransactionRecord { &self.record }
    /// The entry the record appends: its metadata sections as its staged write built them, then its batch.
    pub fn entry(&self) -> Result<rtdb_history::Entry> { self.record.entry(&self.sections) }
    pub fn into_record(self) -> TransactionRecord { self.record }
    pub fn meta(&self) -> &Arc<DbHead> { &self.meta }
    pub fn update_meta(&mut self, update: impl FnOnce(&Arc<DbHead>) -> Result<Arc<DbHead>>) -> Result<()> {
        self.meta = update(&self.meta)?;
        Ok(())
    }
    /// The cut the record publishes at.
    pub fn cut(&self) -> Cut { self.cut }
    /// The live-head memberships this decision requires before its append.
    pub fn escrow_bounds(&self) -> &BTreeSet<rtdb_log::head_annex::EscrowBound> { &self.escrow_bounds }
}

/// What [`TransactState::apply_staged`] hands the writer: the reply, and the rows to absorb.
pub struct Applied {
    pub receipt: Option<Receipt>,
    pub effects: Vec<Effect>,
    pub staged: Option<Arc<StagedWrite>>,
}

/// The receipt route at the database's authenticated predecessor.
pub struct ReceiptRoute {
    pub anchor_owner: ShardId,
    pub coordinator: Option<ShardId>,
}

pub trait ReceiptReplay: Send + Sync {
    fn route(&self, head: &HeadState, receipt: &Receipt, anchor: Place) -> Result<ReceiptRoute>;
    fn owner(&self, head: &HeadState, cell: rtdb_value::cell::Cell) -> ShardId;
    fn block_holder(&self, head: &HeadState, holder: ShardId) -> ShardId;
    fn prepared(&self, head: &HeadState) -> bool;
}

pub struct AlignedReceiptReplay;

impl ReceiptReplay for AlignedReceiptReplay {
    fn route(&self, head: &HeadState, receipt: &Receipt, _: Place) -> Result<ReceiptRoute> {
        if head.meta.placed() || receipt.extension.is_some() {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        Ok(ReceiptRoute { anchor_owner: ShardId::HOME, coordinator: None })
    }

    fn owner(&self, _: &HeadState, _: rtdb_value::cell::Cell) -> ShardId { ShardId::HOME }
    fn block_holder(&self, _: &HeadState, _: ShardId) -> ShardId { ShardId::HOME }
    fn prepared(&self, _: &HeadState) -> bool { false }
}

/// State folded from a single stream. A caller resolves at its fresh committed prefix.
#[derive(Clone)]
pub struct TransactState {
    head: HeadState,
    receipt_replay: &'static dyn ReceiptReplay,
    memory: Arc<MemoryBudget>,
    /// The notice the latest erase folded here owes, which its writer writes before acknowledging.
    owed_notice: Option<OwedNotice>,
    /// How long an adapter receipt answers a retry, before the readable history window caps it.
    adapter_receipt_retention: std::time::Duration,
    /// `domainStorage.legalErasureBound`: the bound this state's decisions stamp an erase's legal deadline with. Replay and a
    /// follower never consult it: a record carries the deadline it stamped.
    legal_erasure_bound: std::time::Duration,
    /// The reads the next record applied derives its index entries from, prefetched at this head ahead of its
    /// synchronous apply ([`Self::index_reads`]).
    index_reads: Option<ReadSet>,
}

/// A decision's view of the state it decides at: the (speculative) head and the reads fetched for it.
pub(crate) struct View<'a> {
    pub(crate) head: &'a HeadState,
    pub(crate) cut: Cut,
    pub(crate) reads: &'a Reads<'a>,
}

impl View<'_> {
    pub(crate) fn meta(&self) -> &DbHead { &self.head.meta }

    pub(crate) fn receipt(&self, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<StoredReceipt>> {
        self.receipt_at(Place::Home, namespace, key)
    }

    /// The stored receipt under `(namespace, key)` at `anchor`.
    pub(crate) fn receipt_at(&self, anchor: Place, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<StoredReceipt>> {
        self.reads.receipt_at(anchor, namespace, key)?.map(|bytes| StoredReceipt::decode(&bytes)).transpose()
    }

    /// The cut of an applied basis of this database id, from `rtdb$batches`.
    pub(crate) fn exact(&self, basis: Basis) -> Result<Cut> {
        exact(self.reads, self.cut, basis)
    }
}

pub(crate) fn exact(reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    if basis.database_id() != head.basis.database_id() || basis.position() > head.basis.position() {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::UNKNOWN_BASIS, "The basis is not an applied cut of this history"));
    }
    if basis == head.basis { return Ok(head); }
    let position = basis.position();
    let system_time = match reads.batch_time(position)? {
        Some(recorded) => recorded,
        None if position == 0 => Timestamp::MIN,
        None => {
            return Err(Anomaly::from_code(
                rtdb_fold_persisted::errors::UNKNOWN_BASIS,
                "No retained batch time establishes the requested cut",
            ));
        }
    };
    Ok(Cut { basis, system_time })
}

/// The cut a claim's basis names (SHARD-v1 §13 A4). A session claim's basis is home's head, which need be no version of
/// the deciding shard's own stream and may lie above its head. A basis of this database that an in-place restore undid
/// is refused first ([`DbHead::check_not_undone`]): every shard records home's restores, so it is refused on every
/// shard as on home. Where the decision at `v` read every other shard complete through `v − 1` ([`Reads::across`]), a
/// basis of this database at or below `v − 1` is an applied cut of the database, and its time is the newest batch at or
/// below it on every shard, each read complete through it (V1, V5): the cut freshness is checked against. A basis at or
/// above `v` is refused. Without reads across shards, at N = 1 and on a shard writer without peers, the basis is
/// [`exact`]'s, as before. Home's global records fold on every shard stamped at home's versions, so the metadata a claim
/// compares with the basis is home's on every shard (V6).
pub(crate) fn claim_cut(meta: &DbHead, reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    if basis.database_id() == head.basis.database_id() {
        meta.check_not_undone(basis.position())?;
    }
    let Some(below) = reads.across().filter(|_| basis.database_id() == head.basis.database_id()) else {
        return exact(reads, head, basis);
    };
    let unknown = |message: &'static str| Anomaly::from_code(rtdb_fold_persisted::errors::UNKNOWN_BASIS, message);
    if basis.position() > below {
        return Err(unknown("The basis is not below the decision's version"));
    }
    match reads.cut_time(basis.position())? {
        Some(system_time) => Ok(Cut { basis, system_time }),
        None if basis.position() == 0 => Ok(Cut { basis, system_time: Timestamp::MIN }),
        None => Err(unknown("No shard's retained batch time establishes the requested cut")),
    }
}

/// Reads of rows by the rules every guard and constraint uses: before a decision, at [`View`];
/// during one, at [`Candidate`] with its own writes on top.
pub(crate) trait Rows {
    fn meta(&self) -> &DbHead;
    fn reads(&self) -> &Reads<'_>;
    fn head(&self) -> Cut;
    /// Every version of one entity, newest first, in the table's current generation.
    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>>;
    /// Every entity of a table, for whole-table predicates.
    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>>;
    /// Entities in `range` visible at `at`, counted beyond `range.n` only as far as needed.
    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64>;

    fn row(&self, table: &TableRef, id: &EntityId, at: Timestamp) -> Result<Option<Version>> {
        Ok(visible(&self.history(table, id)?, at).cloned())
    }

    fn count_at_most(&self, range: &CountRange, default_at: Timestamp) -> Result<bool> {
        let index = self.meta().table(&range.table).and_then(|table| table.indexes.get(&range.index)).cloned()
            .ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "Count guard names an unknown index"))?;
        range.check(&index)?;
        let at = range.valid_at.unwrap_or(default_at);
        Ok(self.count(range, &index, at)? <= range.n)
    }
}

/// Drops the versions a table drop superseded: they predate the table's current generation.
pub(crate) fn current_generation(meta: &DbHead, table: &TableRef, history: Vec<Version>) -> Vec<Version> {
    let generation = meta.table(table).map_or(0, |definition| definition.generation);
    if generation == 0 { return history; }
    history.into_iter()
        .filter(|version| version.cells.is_none() || version.written().is_some_and(|basis| basis.position() >= generation))
        .collect()
}

impl Rows for View<'_> {
    fn meta(&self) -> &DbHead { &self.head.meta }
    fn reads(&self) -> &Reads<'_> { self.reads }
    fn head(&self) -> Cut { self.cut }

    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> {
        Ok(current_generation(self.meta(), table, self.reads.history(table, id)?))
    }

    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        Ok(self.reads.table(table)?.into_iter()
            .map(|(id, history)| (id, current_generation(self.meta(), table, history))).collect())
    }

    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64> {
        self.reads.count(db_writer::count_key(range, index, at))
    }
}

impl TransactState {
    pub fn new(head: HeadState, memory: Arc<MemoryBudget>) -> Self {
        Self {
            head, memory, owed_notice: None,
            receipt_replay: &AlignedReceiptReplay,
            adapter_receipt_retention: super::ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            index_reads: None,
        }
    }

    pub fn with_receipt_replay(mut self, replay: &'static dyn ReceiptReplay) -> Self {
        self.set_receipt_replay(replay);
        self
    }

    pub(crate) fn set_receipt_replay(&mut self, replay: &'static dyn ReceiptReplay) {
        self.receipt_replay = replay;
    }

    /// Authors corrections for an already routed share over this owner's pinned predecessor.
    /// The caller authenticates the grant and owner, and carries the returned section in that owner's decision.
    pub async fn author_owner_text_erase(
        &self, buffers: &Arc<BufferPool>, owner: ShardId, share: &ResolvedTransact,
    ) -> Result<Option<TextEraseCorrections>> {
        if !self.head.meta.placed() || share.text_erase().is_some() {
            return Err(invalid_record());
        }
        if !share.effects.iter().any(Effect::is_erase) || !db_writer::admits_text_erase(&self.head.meta) {
            return Ok(None);
        }
        let receipt = &share.receipt;
        let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
        let row = if share.receipt_elsewhere() {
            None
        } else {
            Some(StoredReceipt::of(receipt.clone(), share)?.row(share.receipt_namespace)?)
        };
        let floor = self.head.catalog().fold().read_floor();
        let record = RecordBody {
            metadata: &share.metadata, effects: &share.effects, request: share.request.as_ref(), text_erase: None,
            text_writes: RecordTextWrites::AuthorOwner(owner), foreign_deadlines: &share.foreign_deadlines, kept_owner: owner,
            row_addresses: RecordRowAddresses::Author(None), erase_by: receipt.erasure,
        };
        let predecessor = self.head.cut();
        let mut held = ReadSet::empty(predecessor);
        let mut admission = read_admission(INDEX_READ_BYTES)?;
        loop {
            let (staged, missing) = {
                let reads = Reads::new(&held, &self.head);
                let staged = stage(&self.head, cut, share.commit_ts, record, row.clone(), floor, &self.memory, share.adapter_frame(), &reads);
                (staged, reads.misses())
            };
            if missing.is_empty() {
                return staged.map(|staged| staged.sections.text_erase);
            }
            held.merge(prefetch(&self.head, buffers, &missing, predecessor, &mut admission).await?)?;
        }
    }

    /// The reads applying `record` derives its index entries from (wave 46 I1, `dev/architecture/index.md`): the
    /// definition registry for typed declarations and writes, and the history of each row written to an indexed table.
    /// A follower and a replay prefetch them at the head and hand them over before the record applies.
    pub fn index_reads(&self, record: &TransactionRecord) -> BTreeSet<ReadKey> {
        let TransactionRecord::Tx(tx) = record;
        let snapshot = self.head.snapshot();
        let mut keys = BTreeSet::new();
        let mut typed_writes = tx.metadata.defines().iter().any(|(table, _)| db_writer::typed_data_table(table));
        let mut sql_vector_rows = false;
        let mut placements = BTreeMap::new();
        for effect in &tx.effects {
            if let Effect::Place { table, placement } = effect {
                placements.insert(table, placement);
                typed_writes |= db_writer::typed_data_table(table);
            }
            let Some(table) = effect.written_table() else { continue };
            let typed = db_writer::typed_data_table(table);
            let sql = self.index_definition(tx, table);
            let sql_indexes = || sql.into_iter().flat_map(|definition| definition.maintained_sql_indexes(tx.receipt.system_time.0));
            if !typed && !sql_indexes().any(|declaration| rtdb_fold_persisted::index::sql::maintained_kind(&declaration.kind)) {
                continue;
            }
            let class = placements.get(table).copied().unwrap_or_else(|| snapshot.placement(table));
            let row_iid = |id: &EntityId, cells: Option<&StructFields<Value>>| {
                rtdb_fold_persisted::live::row_iid(snapshot.lineage_keys(), table, class, id, cells).ok()
            };
            let iid = match effect {
                Effect::Put { cells, .. } => cells.get("_id").and_then(|id| id.owned_entity_id().ok())
                    .and_then(|id| row_iid(&id, Some(cells))),
                Effect::Delete { id, .. } | Effect::Erase { id, .. } => row_iid(id, None),
                Effect::EraseIid { iid, .. } | Effect::DeletePlaced { iid, .. } => Some(*iid),
                // Only legacy SQL checkpoint invalidation can need the erased version to locate its place.
                Effect::EraseVersions { iid, .. } if class.column().is_some_and(|column| column != "_id")
                    && tx.text_erase().is_none_or(|evidence| {
                        evidence.has_sources() && self.head.meta.has_unbacked_text_checkpoints(table)
                    })
                    && sql_indexes().any(|declaration| declaration.kind == rtdb_fold_persisted::index::sql::SEARCH_KIND) => Some(*iid),
                Effect::EraseVersions { .. } | Effect::Place { .. } | Effect::CountGroup { .. } | Effect::CensusIndex { .. }
                | Effect::FamilyErase { .. } | Effect::FoldExpired { .. } | Effect::Anchor { .. } | Effect::Marker { .. }
                | Effect::Closure { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => None,
            };
            if let Some(iid) = iid {
                keys.insert(ReadKey::Point { table: table.clone(), iid });
                typed_writes |= typed;
                sql_vector_rows |= sql_indexes().any(|declaration| declaration.kind == rtdb_format::vector_index_spec::VECTOR_KIND);
            }
        }
        let erase_statistics = tx.effects.iter().any(|effect| needs_legacy_typed_erase(tx, effect));
        if typed_writes || erase_statistics {
            keys.insert(whole_table(&crate::typed::cells::definitions()));
        }
        if typed_writes || erase_statistics || sql_vector_rows {
            router_reads(snapshot, &mut keys);
        }
        keys
    }

    /// Prefetches at this state's head the reads applying `record` derives its index entries from
    /// ([`Self::index_reads`]) through `buffers` and hands them over ([`Self::with_index_reads`]).
    pub async fn prefetch_index_reads(&mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, record: &TransactionRecord) -> Result<()> {
        let TransactionRecord::Tx(tx) = record;
        let mut keys = self.index_reads(record);
        keys.extend(super::adapter_resolve::fence_refunds::replay_reads(&self.head.meta, tx)?);
        if keys.is_empty() {
            return Ok(());
        }
        let mut admission = read_admission(INDEX_READ_BYTES)?;
        let mut reads = prefetch(&self.head, buffers, &keys, self.head.cut(), &mut admission).await?;
        let mut bootstrap = self.sql_epoch_bootstrap_reads(tx, &keys, &reads)?;
        if keys.contains(&whole_table(&crate::typed::cells::definitions())) {
            bootstrap.extend(self.epoch_bootstrap_reads(tx, &reads)?);
        }
        if !bootstrap.is_empty() {
            reads.merge(prefetch(&self.head, buffers, &bootstrap, self.head.cut(), &mut admission).await?)?;
        }
        loop {
            let (checked, missing) = {
                let accessed = Reads::new(&reads, &self.head);
                let view = View { head: &self.head, cut: self.cut(), reads: &accessed };
                let checked = super::adapter_resolve::fence_refunds::check_predecessor(&view, tx)
                    .and_then(|()| super::adapter_resolve::fence_refunds::check_release(&view, tx))
                    .and_then(|()| super::adapter_resolve::fence_refunds::check_abandonment(&view, tx));
                (checked, accessed.misses())
            };
            if missing.is_empty() {
                checked?;
                break;
            }
            reads.merge(prefetch(&self.head, buffers, &missing, self.cut(), &mut admission).await?)?;
        }
        self.with_index_reads(reads);
        Ok(())
    }

    fn index_definition<'a>(&'a self, tx: &'a ResolvedTransact, table: &TableRef) -> Option<&'a BranchTable> {
        tx.metadata.defines().iter().find(|(name, _)| name == table).map(|(_, definition)| definition)
            .or_else(|| self.head.meta.table(table))
            .filter(|definition| !definition.dropped)
    }

    fn sql_epoch_bootstrap_reads(
        &self, tx: &ResolvedTransact, keys: &BTreeSet<ReadKey>, reads: &ReadSet,
    ) -> Result<BTreeSet<ReadKey>> {
        use rtdb_fold_persisted::index::sql::{SEARCH_KIND, put_place};
        use rtdb_format::event::StoredOperation;

        let snapshot = self.head.snapshot();
        let time = tx.receipt.system_time.0;
        let needs = |table: &TableRef, definition: &BranchTable, place: &[u8]| {
            crate::index_derive::needs_epoch_rows(&self.head.meta, definition, table, place, time, tx.text_erase(), tx.text_writes())
        };
        let text = |table: &TableRef| self.index_definition(tx, table).filter(|definition| {
            snapshot.contains_table(table) && definition.maintained_sql_indexes(time).any(|declaration| declaration.kind == SEARCH_KIND)
        });
        let mut bootstrap = BTreeSet::new();
        for key in keys {
            let ReadKey::Point { table, iid } = key else { continue; };
            let Some(definition) = text(table) else { continue; };
            let class = snapshot.placement(table);
            if class.is_home() {
                if needs(table, definition, b"")? { bootstrap.insert(whole_table(table)); }
                continue;
            }
            for event in reads.point(table, *iid)? {
                let StoredOperation::Put(cells) = &event.operation else { continue; };
                let place = put_place(table, class, cells)?;
                if needs(table, definition, &place)? {
                    bootstrap.insert(whole_table(table));
                    break;
                }
            }
        }
        for effect in &tx.effects {
            let Effect::Put { table, cells, .. } = effect else { continue; };
            let Some(definition) = text(table) else { continue; };
            let class = snapshot.placement(table);
            if !class.is_home() && !bootstrap.contains(&whole_table(table))
                && needs(table, definition, &put_place(table, class, cells)?)?
            {
                bootstrap.insert(whole_table(table));
            }
        }
        Ok(bootstrap)
    }

    fn epoch_bootstrap_reads(&self, tx: &ResolvedTransact, reads: &ReadSet) -> Result<BTreeSet<ReadKey>> {
        use crate::typed::{cells, derive};
        use rtdb_typed::{index_projection::index_targets, model::TableName};
        use rtdb_index::projection::Kind;
        use rtdb_value::place::split_key;

        let registry = cells::definitions();
        let mut definitions = derive::registry_definitions(
            reads.range(&registry, &[], &[])?.iter().flat_map(|(_, events)| events.first().cloned()).collect(),
        )?;
        for effect in &tx.effects {
            if let Effect::Put { table, cells, .. } = effect
                && table == &registry
            {
                let defined = crate::typed::cells::decode_definition(cells)?;
                definitions.insert(defined.def.table.clone(), defined);
            }
        }
        let mut keys = BTreeSet::new();
        let text_erase = tx.text_erase();
        for effect in &tx.effects {
            let (table, place) = if let Some(erased) = derive::erased_epoch_place(effect).filter(|_| needs_legacy_typed_erase(tx, effect)) {
                erased
            } else {
                let Some((table, EntityId::Binary(id))) = effect.row_key() else { continue };
                let Some((place, _)) = split_key(&id) else { continue; };
                (table, place.to_vec())
            };
            let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
            let Some(defined) = definitions.get(&name) else { continue };
            if defined.def.valid_time || !self.head.snapshot().contains_table(table) { continue; }
            let definition = tx.metadata.defines().iter().find(|(name, _)| name == table).map(|(_, def)| def)
                .or_else(|| self.head.meta.table(table));
            let generation = definition.map_or(0, |definition| definition.generation);
            let visibility = rtdb_value::labels::Visibility::builtin(table)
                .or_else(|| definition.and_then(|definition| definition.visibility.as_ref()))
                .map(|visibility| visibility.column.as_str());
            if index_targets(defined, generation, tx.receipt.system_time.0).any(|target| {
                matches!(target.projection.kind, Kind::Text { .. })
                    && !text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place))
                    && (needs_legacy_typed_erase(tx, effect)
                        || (!tx.text_writes().is_some_and(|updates| updates.covers(&target.key, &place))
                            && !text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, &place))
                            && self.head.meta.current_text_checkpoint(&target.key, &place, visibility).is_none()))
            }) {
                let (lo, hi) = derive::epoch_place_range(&place);
                keys.insert(ReadKey::Range { table: table.clone(), lo, hi });
            }
        }
        Ok(keys)
    }

    /// Applies a committed `record` another writer decided (a follower's, a replay's, an adopted tail's, a cross-shard
    /// share's) after prefetching its index reads at the head it applies to ([`Self::prefetch_index_reads`]): every
    /// path that applies a decided write rather than staging its own goes through here, so a typed write to a table
    /// with an ordered index derives its entries and never refuses `rtdb/read-set-miss`.
    pub async fn apply_prefetched(
        &mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, position: u64, record: TransactionRecord,
    ) -> Result<Option<Receipt>> {
        self.apply_prefetched_staged(buffers, position, record).await.map(|applied| applied.receipt)
    }

    /// [`Self::apply_prefetched`], answering the write it staged with the receipt: an owner that folds a share it did not
    /// append under its own reservation takes the write's automatic-expiry delta from it (SHARD-v2 R69).
    pub async fn apply_prefetched_staged(
        &mut self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, position: u64, record: TransactionRecord,
    ) -> Result<Applied> {
        self.prefetch_index_reads(buffers, &record).await?;
        self.apply_staged(position, record)
    }

    /// Hands over the reads ([`Self::index_reads`]) the record applied next derives its index entries from, read at
    /// this state's head. A record writing a typed table with none read there refuses `rtdb/read-set-miss`: no entry is
    /// derived from a guess.
    pub fn with_index_reads(&mut self, reads: ReadSet) { self.index_reads = Some(reads); }

    /// This state, keeping adapter receipts for `retention` instead of [`super::ADAPTER_RECEIPT_RETENTION`].
    pub fn with_adapter_receipt_retention(mut self, retention: std::time::Duration) -> Self {
        self.adapter_receipt_retention = retention;
        self
    }

    pub fn adapter_receipt_retention(&self) -> std::time::Duration { self.adapter_receipt_retention }

    /// This state, whose decisions stamp an erase's legal deadline with `bound` (`domainStorage.legalErasureBound`) instead of
    /// the default [`rtdb_history::erasure_time::LEGAL_ERASURE_BOUND`]. The deadline a decision stamps is the receipt's and the
    /// ledger entry's from then on, whatever bound a later state holds.
    pub fn with_legal_erasure_bound(mut self, bound: std::time::Duration) -> Self {
        self.legal_erasure_bound = bound;
        self
    }

    pub fn legal_erasure_bound(&self) -> std::time::Duration { self.legal_erasure_bound }

    pub fn head(&self) -> &HeadState { &self.head }

    /// Folds what a control frame carries, which no transaction does, into the head's metadata through `fold`: its
    /// keeper witness ([`DbHead::witnessed`]), a control section ([`DbHead::fold_control`]) or a SHARD-v1 record
    /// ([`DbHead::fold_shard_record`]). The cut is unchanged.
    /// A `HistoryFloorRaised` moves the head catalog's read floor in the same fold
    /// ([`rtdb_fold_persisted::catalog::BoundedCatalog::with_floor_raised`]), so a read below the raised floor is refused
    /// from the record on, on the writer and on every replica that applies it (spec/history.allium `RaiseFloor`).
    pub fn fold_control(&mut self, fold: impl FnOnce(&DbHead) -> Result<DbHead>) -> Result<()> {
        let meta = Arc::new(fold(self.head.meta.as_ref())?);
        let raised = meta.raised_floor().filter(|raised| raised.time > self.head.catalog().fold().read_floor());
        let mut head = self.head.clone().with_meta(meta);
        if let Some(raised) = raised {
            let catalog = Arc::new(head.catalog().with_floor_raised(raised.time));
            head = head.with_catalog(catalog);
        }
        self.head = head;
        Ok(())
    }

    /// Folds the SHARD-v1 `Place` record `place` at `version` into the placement map, then, at home or at a shard that
    /// still holds ranges, recounts the census over the shard's own ranges. The cut is unchanged.
    pub fn fold_place(&mut self, place: &rtdb_format::log_record::shard::ShardRecord, version: u64, own: rtdb_format::log_record::shard::ShardId) -> Result<()> {
        use rtdb_format::log_record::shard::{ShardId, ShardRecord};

        // A `Place` that gives home cells another shard owned is a merge (SHARD-v2 R60 P1 §3): home's catalog holds it
        // pending, with the cells it moves, from the `Place` until its `Adopted` composes it. Only home's catalog does.
        let moved = match place {
            ShardRecord::Place { places, shard: ShardId::HOME, .. } if own == ShardId::HOME => {
                let placement = self.head.meta.shard_placement();
                let given = rtdb_value::cell::CellMask::of(places.iter()
                    .filter_map(|range| rtdb_fold_persisted::history::PlacedRange::from(range).cells()));
                given.minus(&rtdb_value::cell::CellMask::of(placement.cells_of_at(ShardId::HOME, placement.version())?))
            }
            _ => rtdb_value::cell::CellMask::default(),
        };
        // R79 §3.1: the first `Place` finds the tables declared placed before it, so its trail leaf commits to them.
        let seeded = if self.head.meta.shard_placement().mark_fold_state().placed_from() == 0 {
            let placement = self.head.meta.shard_placement().with_placed_tables(placed_table_oids(&self.head), version);
            self.head.meta.with_shard_placement(placement)
        } else {
            self.head.meta.as_ref().clone()
        };
        let meta = seeded.fold_shard_record(place, version)?;
        let head = self.head.clone().with_meta(Arc::new(meta)).with_pending_merge(rtdb_value::coord::Version(version), moved);
        // The retiring giver still supplies its root to the merge.
        self.head = if own == ShardId::HOME || !head.meta.shard_placement().ranges_of(own).is_empty() {
            head.census_for_shard(own)?
        } else {
            head
        };
        Ok(())
    }

    /// Folds the metadata of home's global record at `version` that names no row on a shard other than home (SHARD-v1
    /// V6), stamped at home's cut, `version` and `time`, the system time home's record took
    /// ([`super::Metadata::fold_global`]).
    pub fn fold_global(&mut self, metadata: &super::Metadata, version: u64, time: Timestamp) -> Result<()> {
        if !metadata.folds_globally() {
            return Ok(());
        }
        let meta = metadata.fold_global(&self.head.meta, version, time)?;
        let index_changes = super::system_tables::meta_index_declaration_changes(&self.head.meta, &meta, version);
        let mut head = self.head.clone().with_meta(Arc::new(meta));
        if !index_changes.is_empty() {
            head = head.with_declared_index_changes(&index_changes)?;
        }
        self.head = head;
        Ok(())
    }

    /// Folds the placement classes `tx`, home's global record, declares into the head's table catalog (SHARD-v1 V6,
    /// §7), as a shard other than home applies it; the cut is unchanged. Answers whether it declared any.
    pub fn fold_declared_placements(&mut self, tx: &super::ResolvedTransact) -> Result<bool> {
        let placements = tx.declared_placements();
        if placements.is_empty() { return Ok(false); }
        self.head = self.head.with_declared_placements(&placements)?;
        Ok(true)
    }

    /// Folds the units `tx`, home's global record at `version`, closes into the shard's erased-units ledger (SHARD-v2
    /// A13), as a shard other than home applies it; the cut is unchanged. Answers whether it closed any.
    pub fn fold_erased_units(&mut self, tx: &super::ResolvedTransact, version: u64) -> Result<bool> {
        let digests = crate::erased_units::closed_by(tx.effects());
        if digests.is_empty() { return Ok(false); }
        let digests: Vec<[u8; 32]> = digests.into_iter().map(|digest| digest.0).collect();
        self.head = self.head.clone().with_meta(Arc::new(self.head.meta.close_units(&digests, version)));
        Ok(true)
    }

    /// The last applied cut.
    pub fn cut(&self) -> Cut { head_cut(&self.head) }

    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    /// Adopts the writer's head once it has absorbed or flushed what this state applied. The
    /// head must be at exactly the applied cut: only its representation may change.
    pub fn rebase(&mut self, head: HeadState) -> Result<()> {
        if head_cut(&head) != self.cut() { return Err(invalid_record()); }
        self.head = head.keeping_successors_of(&self.head);
        Ok(())
    }

    /// The keys a first resolve round of `request` reads. Rounds that depend on earlier reads
    /// (derives, closure folds) ask for the rest through [`Resolved::NeedReads`]. A scoped
    /// request passes its authority: its receipt lives in the admitted namespace.
    pub fn read_keys(&self, request: &GuardedWrite, authority: Option<WriteAuthority<'_>>) -> BTreeSet<ReadKey> {
        read_keys(&self.head.meta, self.head.snapshot(), request, authority)
    }

    pub fn resolve(
        &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier,
    ) -> Result<Resolved> {
        self.resolve_with(request, reads, position, now, features, claims, None)
    }

    /// The driver binds claims and receipt coordinates to the admitted scope.
    #[allow(clippy::too_many_arguments)]
    pub fn resolve_scoped(
        &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, authority: WriteAuthority<'_>,
    ) -> Result<Resolved> {
        self.resolve_with(request, reads, position, now, features, claims, Some(authority))
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_with(
        &self, request: &GuardedWrite, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, authority: Option<WriteAuthority<'_>>,
    ) -> Result<Resolved> {
        let visibility = authority.and_then(|authority| authority.labels).map(|labels| rtdb_value::labels::ReaderScope::scoped(labels.clone()).for_decision());
        let input = Input { request, position, time: None, commit_ts: None, witnessed_lower: None, now, features, claims, authority, visibility: visibility.as_ref(), typed_places: crate::typed::placer::declared_place, single_shard: None, binding_xact: None, counter_epoch: None, legal_erasure_bound: self.legal_erasure_bound, answer_replays: None, committed_fence_head: Some(&self.head().meta), scoped_attempt: None };
        resolve(&self.head, &self.memory, self.adapter_receipt_retention, reads, input)
    }

    pub fn apply(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        self.apply_staged(position, record).map(|applied| applied.receipt)
    }

    /// Folds one committed record. A published record's staged write is applied to this state's
    /// head and returned for the writer's live index.
    pub fn apply_staged(&mut self, position: u64, record: TransactionRecord) -> Result<Applied> {
        let TransactionRecord::Tx(tx) = record;
        self.check_record(position, &tx)?;
        if tx.adapter_frame().is_some() {
            let cut = self.cut();
            let empty = ReadSet::empty(cut);
            let reads = Reads::new(self.index_reads.as_ref().unwrap_or(&empty), &self.head);
            let view = View { head: &self.head, cut, reads: &reads };
            super::adapter_resolve::fence_refunds::check_predecessor(&view, &tx)?;
            super::adapter_resolve::fence_refunds::check_release(&view, &tx)?;
            super::adapter_resolve::fence_refunds::check_abandonment(&view, &tx)?;
        }
        self.publish(tx.receipt.clone(), &tx, tx.effects.clone())
    }

    /// The checks a record must pass at the committed position. A follower holds no read set,
    /// so a check that needs prior rows or receipts is the leader's, made when it resolved.
    fn check_record(&self, position: u64, tx: &ResolvedTransact) -> Result<()> {
        tx.check_anchor_attempts(&self.head.meta)?;
        tx.check_custody_edep()?;
        let receipt = &tx.receipt;
        let head = self.cut();
        // An erase's receipt states the deadline of the bound in force at its commit, which a follower holds no configuration to
        // recompute and never needs to: it checks that an erase states one, no other record does, and that it lies at or after
        // the commit.
        let has_erase = tx.effects.iter().any(Effect::is_erase);
        let erasure_stated = match receipt.erasure {
            Some(deadline) => has_erase && deadline >= receipt.system_time,
            None => !has_erase,
        };
        if let Some(updates) = tx.text_writes() {
            use rtdb_fold_persisted::sections::TextWriteUpdates;
            use rtdb_value::schema::Schema;

            if updates.cut() != (Cut { basis: receipt.basis, system_time: receipt.system_time })
                || !self.head.meta.admitted_schemas().schemas()
                    .any(|(family, id)| family == TextWriteUpdates::NAME && id == TextWriteUpdates::ID)
            {
                return Err(invalid_record());
            }
        }
        if let Some(evidence) = tx.text_erase() {
            use rtdb_fold_persisted::sections::TextEraseCorrections;
            use rtdb_value::schema::Schema;

            let tables: BTreeSet<_> = tx.effects.iter().filter(|effect| effect.is_erase())
                .filter_map(Effect::written_table).collect();
            if !has_erase
                || evidence.cut() != (Cut { basis: receipt.basis, system_time: receipt.system_time })
                || !self.head.meta.admitted_schemas().schemas()
                    .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID)
                || evidence.tables().any(|table| !tables.contains(table))
            {
                return Err(invalid_record());
            }
        }
        // The addresses a share or an adopted copy carries are the commit's own (SHARD-v2 R61): a record never applies the addresses of
        // another version or another database.
        if tx.row_addresses().is_some_and(|addresses| {
            addresses.version().0 != position || addresses.database() != receipt.basis.database_id()
        }) {
            return Err(invalid_record());
        }
        if position <= head.basis.position()
            || receipt.basis.position() != position
            || receipt.basis.database_id() != head.basis.database_id()
            || receipt.system_time == Timestamp::MAX
            || tx.commit_ts == Timestamp::MAX
            || tx.commit_ts < self.head.meta.census_fold().moment_time()
            || (head.basis.position() > 0 && receipt.system_time < head.system_time)
            || receipt.replayed || validate_key(&receipt.key).is_err()
            || (matches!(&receipt.outcome, Outcome::Refused { .. })
                && (!tx.effects.is_empty() || !tx.metadata.is_empty_except_trust_revocations()))
            || !erasure_stated
        {
            return Err(invalid_record());
        }
        super::adapter_resolve::check_record(tx, &self.head, head, self.receipt_replay)?;
        if let Some(authority) = tx.escrow_issuer.as_ref().map(|opening| opening.authority())
            && let Some(floor) = self.head.meta.historical_founder_revision()
        {
            authority.revision_floor().advances(floor)?;
        }
        Ok(())
    }

    /// The writer's own decision, acknowledged: the same fold as [`Self::apply`] of its record,
    /// reusing the write the decision staged instead of staging it again.
    pub fn adopt_staged(&mut self, tx: &ResolvedTransact, write: Arc<StagedWrite>, meta: Arc<DbHead>, cut: Cut) -> Result<Receipt> {
        self.adopt(tx, write, meta, cut)
    }

    pub(super) fn adopt(&mut self, tx: &ResolvedTransact, write: Arc<StagedWrite>, meta: Arc<DbHead>, cut: Cut) -> Result<Receipt> {
        let position = cut.basis.position();
        self.check_record(position, tx)?;
        if cut != (Cut { basis: tx.receipt.basis, system_time: tx.receipt.system_time }) {
            return Err(invalid_record());
        }
        let meta = fold_issuer_revision(meta, tx)?;
        let (taints, owed) = taints(&meta, tx, &tx.effects, &write, position)?;
        let head = HeadState::new(self.head.snapshot().with_applied(&write)?, Arc::clone(self.head.catalog()), meta);
        self.head = fold_placed_tables(head, position);
        self.taint(taints, owed)?;
        Ok(tx.receipt.clone())
    }

    fn publish(&mut self, receipt: Receipt, tx: &ResolvedTransact, effects: Vec<Effect>) -> Result<Applied> {
        let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
        let stored = StoredReceipt::of(receipt.clone(), tx)?;
        // A shard taking over places writes the receipt row only when its anchor place is among them (SHARD-v1 §9).
        let row = if tx.receipt_elsewhere() { None } else { Some(stored.row(tx.receipt_namespace)?) };
        // A record read from an entry stages under the history floor its definitions were decided over, and must build
        // the metadata sections that entry carries: the same definitions and hold address.
        let floor = tx.appended.as_ref().and_then(super::MetadataSections::floor).unwrap_or_else(|| self.head.catalog().fold().read_floor());
        let record = RecordBody {
            metadata: &tx.metadata, effects: &effects, request: tx.request.as_ref(), text_erase: tx.text_erase(),
            text_writes: RecordTextWrites::Carried(tx.text_writes()), foreign_deadlines: &tx.foreign_deadlines, kept_owner: tx.kept_owner(),
            row_addresses: RecordRowAddresses::Replay(tx.appended.as_ref().and_then(|sections| sections.row_addresses.as_ref())),
            erase_by: receipt.erasure,
        };
        let head_at = self.head.cut();
        let reads = self.index_reads.take().filter(|reads| reads.cut() == head_at).unwrap_or_else(|| ReadSet::empty(head_at));
        if receipt.extension.is_some() {
            let reads = Reads::new(&reads, &self.head);
            let view = View { head: &self.head, cut: head_at, reads: &reads };
            super::adapter_resolve::check_binding_copy(&view, &effects, receipt.system_time)?;
        }
        let Staged { write, meta, sections } =
            stage(&self.head, cut, tx.commit_ts, record, row, floor, &self.memory, tx.adapter_frame.as_deref(), &reads)?;
        let meta = fold_issuer_revision(meta, tx)?;
        if tx.appended.as_ref().is_some_and(|appended| !appended.routed && *appended != sections) {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections differ from those staging its record builds"));
        }
        let (taints, owed) = taints(&meta, tx, &effects, &write, cut.basis.position())?;
        let head = HeadState::new(self.head.snapshot().with_applied(&write)?, Arc::clone(self.head.catalog()), meta);
        self.head = fold_placed_tables(head, cut.basis.position());
        self.taint(taints, owed)?;
        Ok(Applied { receipt: Some(receipt), effects, staged: Some(write) })
    }
}

/// The oids of the tables `head`'s table catalog places off home (SHARD-v1 §7), the set R79's fold commits to.
fn placed_table_oids(head: &HeadState) -> BTreeSet<u32> {
    head.snapshot().table_catalog().placements_by_oid().into_iter().map(|(oid, _)| oid).collect()
}

/// R79 §3.1: `head` with the placed tables its catalog holds after the record at `version` folded into the placement map's
/// Mark fold, a trail leaf of its own where the set changed. Only a placed database folds them: one never placed keeps no
/// fold and its bytes are today's (CR8), and the set a first `Place` finds is seeded by [`TransactState::fold_place`].
fn fold_placed_tables(head: HeadState, version: u64) -> HeadState {
    let placement = head.meta.shard_placement();
    if placement.mark_fold_state().placed_from() == 0 {
        return head;
    }
    let oids = placed_table_oids(&head);
    if &oids == placement.mark_fold_state().placed_tables() {
        return head;
    }
    let meta = Arc::new(head.meta.with_shard_placement(placement.with_placed_tables(oids, version)));
    head.with_meta(meta)
}

impl TransactState {
    fn taint(&mut self, taints: Vec<(rtdb_value::coord::Version, CatalogEvent)>, owed: Option<OwedNotice>) -> Result<()> {
        for (at, event) in taints {
            // A root cut while this erase was acknowledged folds its taint already: the cut's `RootPublish` follows it.
            if let CatalogEvent::Erase(taint) = &event
                && self.head.catalog().last_erase(taint.table()).is_some_and(|erase| erase >= at)
            {
                continue;
            }
            self.head = self.head.step(at, &event)?;
        }
        if owed.is_some() { self.owed_notice = owed; }
        Ok(())
    }

    /// The notice the latest erase folded here owes, until a later erase replaces it.
    pub fn owed_notice(&self) -> Option<&OwedNotice> { self.owed_notice.as_ref() }
}

/// The catalog taints a record leaves at `position`, under which files admitted before it are rewritten through the
/// merge (DEC-E8), with the notice its erase owes: every table it erases rows of and, for a custody group it revokes, the
/// revocation, which taints each file whose custody index may hold the group's protected rows, whose clear columns the
/// revocation does not destroy. `after` is the fold metadata the record leaves and `write` the rows it stages, whose
/// erase events name the subjects with the ordinals the fold orders them by. The units an erase by unit closes, its
/// marker puts, are owed too, even by an erase that reached no version: the entry is how its fork family learns them.
fn taints(
    after: &DbHead, tx: &ResolvedTransact, effects: &[Effect], write: &StagedWrite, position: u64,
) -> Result<(Vec<(rtdb_value::coord::Version, CatalogEvent)>, Option<OwedNotice>)> {
    let at = rtdb_value::coord::Version(position);
    let erased = write.erases()?;
    let versions = effects.iter().flat_map(|effect| match effect {
        Effect::EraseVersions { table, iid, versions, .. } => versions.iter().map(|version| (table.clone(), *iid, *version)).collect(),
        _ => Vec::new(),
    }).collect();
    // A scoped erase's share owes no entry of its own (SHARD-v2 §5.1 K7): home writes the erase's one entry from its `Xact`, in
    // version order, before the acknowledgement. Its taints stand.
    let scoped = effects.iter().any(|effect| matches!(effect, Effect::Closure { .. }));
    let t_e = after.head().system_time;
    let (mut taints, owed) = Taint::erased(at, t_e, erased);
    let (exact, owed) = OwedNotice::with_versions(owed, at, t_e, versions);
    taints.extend(exact);
    let units = crate::erased_units::closed_by(effects).into_iter().map(|digest| digest.0).collect();
    let owed = OwedNotice::with_units(owed, at, t_e, units);
    // A fork family member's resolution owes its own entry, naming the family erase it resolves and its units.
    let resolved = effects.iter().filter_map(|effect| match effect {
        Effect::FamilyErase { issuer, position, units } => Some(((*issuer, *position), units.clone())),
        _ => None,
    }).collect();
    let owed = OwedNotice::with_resolution(owed, at, t_e, resolved);
    let owed = owed.map(|notice| notice.with_kept_totals(effects.iter().flat_map(|effect| {
        let (table, counts) = match effect {
            Effect::EraseVersions { table, kept_counts, .. } => (Some(table), Some(kept_counts)),
            _ => (None, None),
        };
        table.into_iter().zip(counts).flat_map(|(table, counts)| {
            let generation = after.table(table).map_or(0, |definition| definition.generation);
            counts.iter().map(move |count| rtdb_index::kept_total::KeptTotalIdentity {
                database: after.head().basis.database_id(), table: table.clone(),
                index: count.index.clone(), generation, projection: count.projection,
            })
        })
    }).collect()));
    let owed = owed.filter(|_| !scoped).map(|notice| -> Result<_> {
        Ok(notice.with_purged_generations(tx.purged_generations()?).with_anchors(tx.erased_anchor_keys()?).with_custody_edep(tx.custody_edep()))
    }).transpose()?;
    Ok((taints.into_iter().map(|event| (at, event)).collect(), owed))
}

/// Everything one resolve takes besides the state it reads.
#[derive(Clone, Copy)]
pub(crate) struct Input<'a> {
    pub(crate) request: &'a GuardedWrite,
    pub(crate) position: u64,
    /// The time the grant of `position` assigned, which the decision takes as its own; `None` where no grant assigned
    /// one, and the decision assigns its time after the head's.
    pub(crate) time: Option<super::frame::GrantedTime>,
    /// The keeper-witnessed commit time recorded for the batch.
    pub(crate) commit_ts: Option<Timestamp>,
    pub(crate) witnessed_lower: Option<Timestamp>,
    pub(crate) now: Timestamp,
    pub(crate) features: &'a [&'a str],
    pub(crate) claims: &'a dyn ClaimVerifier,
    pub(crate) authority: Option<WriteAuthority<'a>>,
    pub(crate) visibility: Option<&'a rtdb_value::labels::DecisionVisibility>,
    pub(crate) answer_replays: Option<&'a super::answer_replay::AnswerReplays>,
    pub(crate) committed_fence_head: Option<&'a DbHead>,
    pub(crate) scoped_attempt: Option<rtdb_format::log_record::shard::FreezeAttempt>,
    /// The shard deciding a single shard's write (SHARD-v2 R59, [`crate::decide::WriteContext::single_shard`]).
    pub(crate) single_shard: Option<rtdb_format::log_record::shard::ShardId>,
    pub(crate) binding_xact: Option<crate::decide::BindingXact<'a>>,
    pub(crate) counter_epoch: Option<rtdb_value::coord::WriterEpoch>,
    /// Locates a typed row's place name under its table (SHARD-v2 R33).
    pub(crate) typed_places: crate::typed::placer::TypedPlaces,
    /// The bound an erase's receipt stamps its legal deadline with ([`TransactState::legal_erasure_bound`]).
    pub(crate) legal_erasure_bound: std::time::Duration,
}

/// Resolves `input.request` at `head`, through `set`. A decision that missed a read reports every
/// key it missed instead of its outcome, whatever that outcome would have been.
pub(super) fn resolve(
    head: &HeadState, memory: &Arc<MemoryBudget>, adapter_receipt_retention: std::time::Duration, set: &ReadSet,
    input: Input<'_>,
) -> Result<Resolved> {
    prepare(head, memory, set, input.request.adapter_submit().map(|(_, submit)| submit), |view| {
        super::decide::decide_request(view, input, adapter_receipt_retention)
    })
}

pub(crate) fn prepare(
    head: &HeadState, memory: &Arc<MemoryBudget>, set: &ReadSet,
    submit: Option<&rtdb_typed::submit::Submit>,
    decide: impl FnOnce(&View<'_>) -> Result<super::decide::Decision>,
) -> Result<Resolved> {
    let reads = Reads::new(set, head);
    let view = View { head, cut: head_cut(head), reads: &reads };
    let result = decide(&view);
    let misses = reads.misses();
    if !misses.is_empty() || matches!(&result, Err(error) if db_writer::needs_reads(error)) {
        return Ok(Resolved::NeedReads(misses));
    }
    match result? {
        super::decide::Decision::Answer(receipt) => Ok(Resolved::Answered(receipt)),
        super::decide::Decision::NotYet { retry_after } => Ok(Resolved::NotYet { retry_after }),
        super::decide::Decision::Append { position, mut tx, cut, escrow_bounds } => {
            if tx.adapter_frame.is_none() {
                let cancelled = super::adapter_resolve::cancelled_deadlines(&view, &tx.row_removals());
                let misses = reads.misses();
                if !misses.is_empty() {
                    return Ok(Resolved::NeedReads(misses));
                }
                tx.receipt.cancelled_deadlines = cancelled?;
            }
            let stored = StoredReceipt::of(tx.receipt.clone(), &tx)?;
            let row = stored.row(tx.receipt_namespace)?;
            let floor = head.catalog().fold().read_floor();
            let mut keys = set.reaction_keys().cloned().unwrap_or_default();
            if let Some(submit) = submit.filter(|submit| submit.has_reaction_edits())
                && let Some(frame) = tx.adapter_frame().map(crate::adapter::SubmitFrame::decode).transpose()?
                && let rtdb_typed::judge::BatchOutcome::Writes { branch, .. } = frame.outcome()
            {
                let ops = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
                keys.extend(ops.iter().filter_map(|op| match op {
                    rtdb_typed::submit::Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Enroll(interest)) => Some(interest),
                    _ => None,
                }));
            }
            let receipt_keys = if !head.meta.placed() && !keys.is_empty()
                && tx.effects.iter().filter_map(Effect::written_table).any(db_writer::typed_data_table)
            {
                let definitions = super::adapter_resolve::definitions(&view);
                let misses = reads.misses();
                if !misses.is_empty() {
                    return Ok(Resolved::NeedReads(misses));
                }
                let mut definitions = definitions?;
                let registry = crate::typed::cells::definitions();
                for effect in &tx.effects {
                    if let Effect::Put { table, cells, .. } = effect && *table == registry {
                        let defined = crate::typed::cells::decode_definition(cells)?;
                        definitions.insert(defined.def.table.clone(), defined);
                    }
                }
                Some(ReceiptKeys::bind(&keys, definitions)?)
            } else {
                None
            };
            let record = RecordBody {
                metadata: &tx.metadata, effects: &tx.effects, request: tx.request.as_ref(), text_erase: None,
                text_writes: RecordTextWrites::Author, foreign_deadlines: &tx.foreign_deadlines, kept_owner: tx.kept_owner(),
                row_addresses: RecordRowAddresses::Author(receipt_keys.as_ref()), erase_by: tx.receipt.erasure,
            };
            // The write's index entries derive from the histories of the rows it writes: one the decision did not read is
            // prefetched, and the request decides again.
            let staged = stage(head, cut, tx.commit_ts, record, Some(row), floor, memory, tx.adapter_frame.as_deref(), &reads);
            let misses = reads.misses();
            if !misses.is_empty() {
                return Ok(Resolved::NeedReads(misses));
            }
            let Staged { write, meta, sections } = staged?;
            let meta = fold_issuer_revision(meta, &tx)?;
            if sections.text_writes.is_some() || sections.text_erase.is_some() || sections.row_addresses.is_some() {
                tx.appended = Some(sections.clone());
            }
            let record = TransactionRecord::Tx(tx);
            Ok(Resolved::Decided(PreparedAppend { position, record, meta, sections, cut, escrow_bounds }, write))
        }
    }
}

fn fold_issuer_revision(mut meta: Arc<DbHead>, tx: &ResolvedTransact) -> Result<Arc<DbHead>> {
    if let Some(opening) = &tx.escrow_issuer {
        let authority = opening.authority();
        Arc::make_mut(&mut meta).fold_founder_revision(authority.founder(), authority.revision_floor())?;
    }
    Ok(meta)
}

fn needs_legacy_typed_erase(tx: &ResolvedTransact, effect: &Effect) -> bool {
    crate::typed::derive::erased_epoch_place(effect).is_some_and(|(table, place)| {
        tx.text_erase().is_none_or(|evidence| evidence.has_sources() && !evidence.covers_place(table, &place))
    })
}

pub fn read_keys_for_write(
    meta: &DbHead,
    snapshot: &rtdb_fold_persisted::snapshot::Snapshot,
    request: &GuardedWrite,
    authority: Option<WriteAuthority<'_>>,
) -> BTreeSet<ReadKey> {
    read_keys(meta, snapshot, request, authority)
}

fn router_reads(snapshot: &rtdb_fold_persisted::snapshot::Snapshot, keys: &mut BTreeSet<ReadKey>) {
    let routers = crate::typed::routers::router_generations_table();
    if snapshot.contains_table(&routers) {
        keys.insert(whole_table(&routers));
        keys.insert(whole_table(&crate::typed::routers::router_models_table()));
    }
}

/// The keys every decision of `request` reads before it can say anything: its receipt, the rows
/// its guards and writes name, and the tables its whole-table predicates scan.
/// A written row of a placed table is read at the place its locality value gives it (SHARD-v1 §7); one whose locality
/// value the request does not name is left to the decision, which refuses it or asks for the read it keyed.
pub(super) fn read_keys(
    meta: &DbHead, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, request: &GuardedWrite, authority: Option<WriteAuthority<'_>>,
) -> BTreeSet<ReadKey> {
    let lineage_keys = snapshot.lineage_keys();
    let point = |table: &TableRef, id: &EntityId| point(lineage_keys, table, id);
    let rows = |table: &TableRef| rtdb_value::id::RowIids::new(lineage_keys.table(table), snapshot.placement(table).clone());
    let written = |table: &TableRef, id: &EntityId, locality: Option<&EntityId>| {
        rows(table).of(id, locality).map(|iid| ReadKey::Point { table: table.clone(), iid })
    };
    let mut keys = BTreeSet::new();
    let namespace = request.receipt_namespace(authority.map(|authority| authority.receipt_namespace));
    keys.insert(ReceiptRow::read_key_at(request.anchor, namespace, &request.key));
    for guard in request.requires.iter().chain(&request.guards) {
        match guard {
            Guard::Version { table, id, .. } => { keys.insert(point(table, id)); }
            Guard::CountAtMost { range, .. } => {
                if let (Some(at), Some(index)) = (range.valid_at, count_index(meta, range)) {
                    keys.insert(db_writer::count_key(range, index, at));
                }
            }
            Guard::Unchanged(_) => {}
        }
    }
    if let Some(adapter) = &request.adapter {
        super::adapter_resolve::read_keys(lineage_keys, &|table| snapshot.placement(table).clone(), adapter, meta, &mut keys);
        router_reads(snapshot, &mut keys);
        for table in adapter.submit.tables() {
            constrained(meta, &table.table_ref(), &mut keys);
        }
    }
    for branch in [&request.then, &request.otherwise] {
        for effect in &branch.catalog {
            match effect {
                CatalogEffect::Declare {
                    table,
                    change: Declaration::Schema(_)
                        | Declaration::Index(_)
                        | Declaration::SideIndex(_)
                        | Declaration::DropIndex(_)
                        | Declaration::Visibility(_)
                        | Declaration::Place(_),
                } => {
                    keys.insert(whole_table(table));
                }
                CatalogEffect::Declare { .. } => {}
            }
        }
        for effect in &branch.rows {
            match effect {
                RowEffect::Put { table, rows: put, .. } => {
                    let column = rows(table).locality_column().map(str::to_owned);
                    keys.extend(put.iter().filter_map(|row| {
                        let locality = column.as_deref().and_then(|column| match row.cells.get(column) {
                            Some(Cell::Value(value)) => value.owned_entity_id().ok(),
                            _ => None,
                        });
                        written(table, &row.id, locality.as_ref())
                    }));
                    for row in put {
                        if let Some(Cell::Value(units)) = row.cells.get(rtdb_typed::model::UNITS) {
                            keys.extend(unit_markers(lineage_keys, Some(units)));
                        }
                    }
                    constrained(meta, table, &mut keys);
                }
                RowEffect::Delete { table, ids, .. } | RowEffect::Erase { table, ids, .. } => {
                    keys.extend(ids.iter().filter_map(|id| written(table, id, None)));
                    constrained(meta, table, &mut keys);
                }
                RowEffect::ErasePlaced { table, rows: erased, .. } | RowEffect::DeletePlaced { table, rows: erased, .. } => {
                    keys.extend(erased.iter().filter_map(|row| written(table, &row.id, Some(&row.locality))));
                    constrained(meta, table, &mut keys);
                }
            }
        }
    }
    keys
}

/// The marker reads of the units a put's `_units` cell names, which the erased-unit rule reads
/// ([`rtdb_typed::erase::check_units`]).
fn unit_markers<'k>(lineage_keys: &'k rtdb_keys::lineage::LineageKeys, units: Option<&Value>) -> impl Iterator<Item = ReadKey> + 'k {
    crate::erased_units::row_units(units).into_iter()
        .map(move |unit| point(lineage_keys, &crate::erased_units::marker_table(), &crate::erased_units::marker_id(&unit)))
}

/// A range constraint is a count; a grouped one is the fold's own count, read from the metadata.
fn constrained(meta: &DbHead, table: &TableRef, keys: &mut BTreeSet<ReadKey>) {
    let Some(definition) = meta.table(table) else { return; };
    for range in definition.constraints.values() {
        if let (Some(at), Some(index)) = (range.valid_at, count_index(meta, range)) {
            keys.insert(db_writer::count_key(range, index, at));
        }
    }
}

fn count_index<'m>(meta: &'m DbHead, range: &CountRange) -> Option<&'m IndexDefinition> {
    meta.table(&range.table)?.indexes.get(&range.index)
}
