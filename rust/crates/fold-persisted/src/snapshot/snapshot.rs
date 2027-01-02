use rtdb_storage_encoding::ordered::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::{any::Any, borrow::Cow};

use rtdb_storage_encoding::byte_sum::ByteSum;
use crate::snapshot::hold::SnapshotMemos;
use crate::snapshot::{ShownRows, TableDrops};
use crate::snapshot::read_caps::{check_time, Change, OutOfHistory, ReadCaps};
use crate::snapshot::snapshot_step;

use {
    rtdb_storage_encoding::{id::{StatsSeed, TableIids}, coord::Version, position::{TransactionKey, same_tx_basis}},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{logical::LogicalType, id::TableRef},
    rtdb_keys::lineage::LineageKeys,
};

use rtdb_catalog::{CatalogTrie, TrieCatalog};
use crate::history::DbHead;
use rtdb_fold_core::erasure::LineageErasures;
use crate::live::{absorbs_column_types, LiveIndex, LiveTable, StagedWrite, TransactionBase};
use rtdb_format::catalog::entry::TableEntry;
use rtdb_catalog::TableCatalog;
use rtdb_schema_vocab::relation_types::{absent_type, merge_column_types};
use rtdb_index::section::SectionKey;

#[derive(Clone, Debug)]
enum LayerSource {
    /// A transaction's private overlay has no decided writes.
    Private,
    /// One or more contiguous decided writes coalesced into `rows`, kept in commit order for `index_overlays`.
    Staged(Arc<[Arc<StagedWrite>]>),
}

#[derive(Clone, Debug)]
struct LayeredTable {
    rows: Arc<LiveTable>,
    source: LayerSource,
}

impl LayeredTable {
    fn index_overlays<'a>(
        &'a self, key: &'a rtdb_index::section::SectionKey,
    ) -> impl Iterator<Item = Option<&'a [rtdb_index::section::SignedEntry]>> + 'a {
        let is_private = matches!(self.source, LayerSource::Private);
        let private = snapshot_step::private_overlay_emits_none(is_private, self.rows.row_count()).then_some(None);
        let staged = match &self.source {
            LayerSource::Private => &[][..],
            LayerSource::Staged(writes) => writes.as_ref(),
        };
        private.into_iter().chain(
            staged.iter().filter(move |write| {
                let rows = write.tables().get(&key.table).map(|w| w.row_count());
                let position = write.tx_key().version().map(|version| version.0);
                snapshot_step::staged_write_applies_to_section(rows, position, key.generation)
            }).map(move |write| write.index().get(key).map(Vec::as_slice)),
        )
    }
}

#[derive(Debug)]
struct VisibleState {
    trie_catalog: Arc<TrieCatalog>,
    table_catalog: Arc<TableCatalog>,
    durable: Arc<LiveIndex>,
    layered: BTreeMap<TableRef, Vec<LayeredTable>>,
    staged_times: imbl::OrdMap<u64, Timestamp>,
    basis: Option<TransactionKey>,
    caps: ReadCaps,
    /// The time of the transaction whose own writes this snapshot layers, set before its first write.
    transaction_time: Option<Timestamp>,
    /// The history floor the read law admitted this snapshot above: no cap may lower it below, and no query reads a
    /// version that ended at or below it.
    read_floor: Timestamp,
    lineage_keys: LineageKeys,
    erased: Arc<LineageErasures>,
    /// The masks this read was admitted under, which hold the erase of every patch it reads. `None` for a head that no masks
    /// were admitted to, as a replay folds it.
    admitted: Option<Arc<LineageErasures>>,
    label_columns: Arc<BTreeMap<TableRef, String>>,
    drops: Option<TableDrops>,
    remask: Option<RemaskHandle>,
    /// What the write that is decided on this snapshot looked up itself. Every other reader has none.
    looked_up: Option<Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>,
    memos: SnapshotMemos,
}

/// A passive [`rtdb_erase_ledger::erase_ledger::ErasureReader`] bound to a captured ledger mark, which a snapshot carries
/// without printing.
#[derive(Clone)]
struct RemaskHandle {
    reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    ledgers: Arc<rtdb_fold_core::erasure::LedgerMark>,
}

/// How many entries of a ledger one question reads at a time.
const LEDGER_READS: usize = 16;

/// Identity of one table's immutable committed storage state on a clean snapshot
/// (no overlays, read caps, read floor, or table drops).
/// Holds `Weak` handles so allocation addresses cannot be ABA-reused while held.
#[derive(Clone)]
pub struct TableIdentity {
    segments: Vec<std::sync::Weak<LiveTable>>,
    /// Exact flushed trie `(metadata_key, data_key)` object keys for this table.
    tries: Vec<(rtdb_unit_contract::ObjectKey, rtdb_unit_contract::ObjectKey)>,
    /// `None` when the snapshot had no lineage erasures; `Some(weak)` otherwise.
    erased: Option<std::sync::Weak<LineageErasures>>,
    /// The masks that the snapshot was admitted under. They hide no row, but a read may refuse a file that they do not cover.
    admitted: Option<std::sync::Weak<LineageErasures>>,
}

impl TableIdentity {
    /// Whether `snap` still holds the exact same live segments, flushed tries, and lineage-erasure
    /// state for `table` under the same admitted masks, with no overlays, caps, read floor, or drops.
    pub fn matches(&self, snap: &Snapshot, table: &TableRef) -> bool {
        if !snap.is_clean_committed() {
            return false;
        }
        let held = self.erased.as_ref().map(|erased| {
            snapshot_step::same_object(erased.strong_count(), erased.as_ptr() == Arc::as_ptr(&snap.visible.erased))
        });
        if !snapshot_step::same_erasures(held, snap.visible.erased.is_empty()) {
            return false;
        }
        let admitted = self.admitted.as_ref().map(|admitted| {
            snapshot_step::same_object(
                admitted.strong_count(), snap.visible.admitted.as_ref().is_some_and(|now| admitted.as_ptr() == Arc::as_ptr(now)),
            )
        });
        if !snapshot_step::same_erasures(admitted, snap.visible.admitted.is_none()) {
            return false;
        }
        let current_tries = snap.visible.trie_catalog.current_tries(table);
        if self.tries.len() != current_tries.len() {
            return false;
        }
        for ((meta, data), trie) in self.tries.iter().zip(current_tries.iter()) {
            if *meta != trie.metadata_key() || *data != trie.data_key() {
                return false;
            }
        }
        let mut iter = snap.visible.applied_segments(table);
        for weak in &self.segments {
            let Some(seg) = iter.next() else { return false };
            if !snapshot_step::same_object(weak.strong_count(), weak.as_ptr() == Arc::as_ptr(seg)) {
                return false;
            }
        }
        iter.next().is_none()
    }
}

impl Snapshot {
    fn is_clean_committed(&self) -> bool {
        let visible = &self.visible;
        let time_open = snapshot_step::cap_hides_nothing(
            visible.caps.time.map(|cap| cap.0), visible.basis.map(|basis| basis.system_time.0),
        );
        snapshot_step::shows_committed(
            !visible.layered.is_empty(), visible.caps.position.is_some(), time_open, visible.read_floor.0,
            visible.drops.is_some(),
        )
    }

    /// Captures the exact immutable live-segment and erasure identity for `table`
    /// when this snapshot has no overlays, caps, read floor, or drops.
    pub fn table_identity(&self, table: &TableRef) -> Option<TableIdentity> {
        if !self.is_clean_committed() {
            return None;
        }
        let erased = (!self.visible.erased.is_empty())
            .then(|| Arc::downgrade(&self.visible.erased));
        let tries = self
            .visible
            .trie_catalog
            .current_tries(table)
            .iter()
            .map(|trie| (trie.metadata_key(), trie.data_key()))
            .collect();
        Some(TableIdentity {
            segments: self.visible.applied_segments(table).map(Arc::downgrade).collect(),
            tries,
            erased,
            admitted: self.visible.admitted.as_ref().map(Arc::downgrade),
        })
    }
}

/// Rows of old erases that one question read from the ledger ([`Snapshot::left_rows`]).
#[derive(Debug)]
pub struct LeftRows {
    rows: Arc<LineageErasures>,
    /// Held for as long as the rows are.
    charges: Vec<Arc<rtdb_budget::memory::MemoryReservation>>,
}

impl LeftRows {
    /// Whether an erase among them hides every version that `page` of `table` may hold.
    pub fn explains(&self, table: &TableRef, page: &rtdb_fold_core::erasure::MissingPage) -> bool { self.rows.explains(table, page) }
}

impl std::fmt::Debug for RemaskHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("RemaskHandle").finish_non_exhaustive()
    }
}

impl Clone for VisibleState {
    fn clone(&self) -> Self {
        Self {
            trie_catalog: Arc::clone(&self.trie_catalog),
            table_catalog: Arc::clone(&self.table_catalog),
            durable: Arc::clone(&self.durable),
            layered: self.layered.clone(),
            staged_times: self.staged_times.clone(),
            basis: self.basis,
            caps: self.caps,
            transaction_time: self.transaction_time,
            read_floor: self.read_floor,
            lineage_keys: self.lineage_keys.clone(),
            erased: Arc::clone(&self.erased),
            admitted: self.admitted.clone(),
            label_columns: Arc::clone(&self.label_columns),
            drops: self.drops.clone(),
            remask: self.remask.clone(),
            looked_up: self.looked_up.clone(),
            memos: SnapshotMemos::default(),
        }
    }
}

impl VisibleState {
    fn applied_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> + 'a {
        self.durable.table_segments(table)
    }

    fn layers(&self, table: &TableRef) -> impl DoubleEndedIterator<Item = &LayeredTable> {
        self.layered.get(table).into_iter().flatten()
    }

    fn contains_table(&self, table: &TableRef) -> bool {
        snapshot_step::snapshot_contains_table(
            self.table_catalog.tables().contains_key(table),
            self.applied_segments(table).next().is_some(),
            self.layered.contains_key(table),
        )
    }

}

/// The masks of a snapshot, as another view of its head takes them over.
#[derive(Clone, Debug)]
pub(crate) struct SnapshotMasks {
    erased: Arc<LineageErasures>,
    admitted: Option<Arc<LineageErasures>>,
}

impl SnapshotMasks {
    /// No masks were admitted.
    pub(crate) fn none() -> Self { Self { erased: LineageErasures::none(), admitted: None } }
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub(crate) cold_successors: Arc<dyn rtdb_catalog::Successors>,
    visible: Arc<VisibleState>,
    mask_history: Option<Arc<DbHead>>,
    expiry_floor: Option<Timestamp>,
}

impl Snapshot {
    pub fn new(trie_catalog: Arc<TrieCatalog>, table_catalog: Arc<TableCatalog>, live: Arc<LiveIndex>, lineage_keys: LineageKeys) -> Self {
        let basis = live.latest_completed_tx();
        let caps = ReadCaps::durable(basis.map(|key| key.system_time));
        Self {
            visible: Arc::new(VisibleState {
                trie_catalog, table_catalog, durable: live, layered: BTreeMap::new(), staged_times: imbl::OrdMap::new(),
                basis, caps, transaction_time: None, read_floor: Timestamp::MIN, lineage_keys, erased: LineageErasures::none(), admitted: None,
                label_columns: Arc::default(), drops: None, remask: None, looked_up: None, memos: SnapshotMemos::default(),
            }),
            cold_successors: Arc::new(rtdb_catalog::NoSuccessors),
            mask_history: None,
            expiry_floor: None,
        }
    }

    /// The key of this database's lineage, which every iid it writes or looks up is derived under.
    pub fn lineage_keys(&self) -> &LineageKeys { &self.visible.lineage_keys }

    /// The iids of `table` in this database.
    pub fn iids(&self, table: &TableRef) -> TableIids { self.visible.lineage_keys.table(table) }

    /// The iids `table`'s rows are found under by their `_id`.
    /// Refuses a placed table, whose rows' iids take their place from a locality value the `_id` does not name.
    pub fn id_iids(&self, table: &TableRef) -> Result<TableIids> {
        if !self.placement(table).is_home() {
            return Err(Anomaly::from_code(crate::errors::PLACED_NOT_ID_KEYED, "A placed table's rows are not keyed by their _id alone"));
        }
        Ok(self.iids(table))
    }

    /// How `table`'s rows are found from the values a read binds: by `_id` at `Home`, and by `_id` and locality value
    /// in a placed table (SHARD-v1 §7).
    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_storage_encoding::id::RowIids> {
        Ok(rtdb_storage_encoding::id::RowIids::new(self.iids(table), self.placement(table).clone()))
    }

    /// The iid `table` keys the row `id` under, whose put carries `document`: see [`crate::live::row_iid`].
    pub fn row_iid(
        &self, table: &TableRef, id: &rtdb_storage_encoding::id::EntityId, document: Option<&StructFields<rtdb_storage_encoding::value::Value>>,
    ) -> Result<rtdb_storage_encoding::id::Iid> {
        crate::live::row_iid(self.lineage_keys(), table, self.placement(table), id, document)
    }

    /// `table`'s placement class (SHARD-v1 §7): `Home` unless a committed write declared it placed.
    pub fn placement(&self, table: &TableRef) -> &rtdb_storage_encoding::id::PlacementClass { self.visible.table_catalog.placement(table) }

    /// The erases of this database's lineage chain its reads apply: every version they name at or below their `t_e`
    /// reads as absent, unflushed rows included.
    pub fn lineage_erasures(&self) -> &Arc<LineageErasures> { &self.visible.erased }

    /// Whether an erase of the chain closed one of `units`, for whoever takes a new version
    /// ([`rtdb_erase_ledger::erase_ledger::closes_one`]). A write that looked units up itself finds its own answers here.
    pub fn closes_one(&self, units: impl IntoIterator<Item = [u8; 32]>) -> rtdb_value::error::Result<bool> {
        rtdb_erase_ledger::erase_ledger::closes_one(self.lineage_erasures(), self.visible.looked_up.as_deref(), units)
    }

    /// The same snapshot with its durable live index replaced (e.g. after in-place erasure masking),
    /// preserving read floor, drops, label columns, and masks while resetting cached memos.
    pub(crate) fn with_durable_live(mut self, live: Arc<LiveIndex>) -> Self {
        let basis = live.latest_completed_tx();
        let visible = self.visible_mut();
        visible.durable = live;
        visible.basis = basis;
        visible.caps = ReadCaps::durable(basis.map(|key| key.system_time));
        self
    }

    /// The same snapshot for the decision of the write that keeps its answers in `own`.
    pub fn asking(mut self, own: &Arc<rtdb_erase_ledger::looked_up::OwnAnswers>) -> Self {
        self.visible_mut().looked_up = Some(Arc::clone(own));
        self
    }

    /// The same snapshot reading under `erased` on its receiving history.
    pub fn with_lineage_erasures(mut self, erased: Arc<LineageErasures>) -> Self {
        let admitted = Some(Arc::clone(&erased));
        match snapshot_step::mask_install_action(
            Arc::ptr_eq(&self.visible.erased, &erased),
            self.visible.admitted.is_some(),
        ) {
            snapshot_step::MaskInstallAction::KeepUnchanged => self,
            snapshot_step::MaskInstallAction::RecordAdmittedOnly => {
                self.visible_mut().admitted = admitted;
                self
            }
            snapshot_step::MaskInstallAction::ProjectAndInstall => self.masked_by(erased, admitted),
        }
    }

    /// The same snapshot with the rows its masks hide shown again, for a caller that applies those masks itself. The patches of
    /// its files are still judged by the masks it was admitted under.
    pub fn without_masks(self) -> Self {
        let admitted = self.visible.admitted.clone();
        self.masked_by(Arc::new(LineageErasures::default()), admitted)
    }

    /// This snapshot under `masks`, taken from another view of its head.
    pub(crate) fn with_masks(self, masks: SnapshotMasks) -> Self {
        let SnapshotMasks { erased, admitted } = masks;
        if snapshot_step::with_masks_noop(
            Arc::ptr_eq(&self.visible.erased, &erased),
            admitted.is_none(),
            self.visible.admitted.is_none(),
        ) {
            return self;
        }
        self.masked_by(erased, admitted)
    }

    pub(crate) fn masks(&self) -> SnapshotMasks {
        SnapshotMasks { erased: Arc::clone(&self.visible.erased), admitted: self.visible.admitted.clone() }
    }

    fn masked_by(mut self, erased: Arc<LineageErasures>, admitted: Option<Arc<LineageErasures>>) -> Self {
        let erased = match &self.mask_history {
            Some(history) => project_masks(history, erased),
            None => erased,
        };
        // Materialize the immutable admission commitment once per changed
        // mask. A later closure page need only consult its own dependencies.
        let _ = erased.closure_revision();
        let visible = self.visible_mut();
        visible.erased = erased;
        visible.admitted = admitted;
        self
    }

    pub(crate) fn with_erase_history(mut self, history: &Arc<DbHead>) -> Self {
        let same_ptr = self.mask_history.as_ref().is_some_and(|previous| Arc::ptr_eq(previous, history));
        let same_history = self.mask_history.as_ref().is_some_and(|previous| previous.same_erase_history(history));
        let erased = match snapshot_step::erase_history_action(same_ptr, same_history) {
            snapshot_step::EraseHistoryAction::SamePtrNoop => return self,
            snapshot_step::EraseHistoryAction::KeepMasksUpdateHistory => Arc::clone(&self.visible.erased),
            snapshot_step::EraseHistoryAction::ProjectMasksUpdateHistory => project_masks(history, Arc::clone(&self.visible.erased)),
        };
        self.visible_mut().erased = erased;
        self.mask_history = Some(Arc::clone(history));
        self
    }

    /// The same snapshot, whose reads ask `reader` once for what a missing key's explanation may have missed past
    /// `ledgers`.
    pub(crate) fn set_erasure_reader(
        &mut self,
        reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
        ledgers: Arc<rtdb_fold_core::erasure::LedgerMark>,
    ) {
        self.visible_mut().remask = Some(RemaskHandle { reader, ledgers });
    }

    /// This snapshot's lineage erasures re-read once past its ancestors' moved marks; `None` where none moved or no
    /// re-read applies.
    pub async fn remasked(&self) -> rtdb_value::error::Result<Option<Arc<rtdb_fold_core::erasure::LineageErasures>>> {
        match &self.visible.remask {
            Some(handle) => {
                let remasked = handle.reader.remasked(&handle.ledgers, &self.visible.erased).await?;
                Ok(remasked.map(|masks| match &self.mask_history {
                    Some(history) => project_masks(history, masks),
                    None => masks,
                }))
            }
            None => Ok(None),
        }
    }

    /// The rows of `tables`, or of every table, that this snapshot's masks left in the ledger, bound to its history. `None`
    /// where they left out none of them, which costs nothing. The rows are charged to `memory` and stay for as long as the
    /// caller keeps them, which is one question. A ledger that cannot be read refuses `rtdb.erasure/erases-not-known`.
    pub async fn left_rows(&self, tables: Option<&BTreeSet<TableRef>>, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<Option<LeftRows>> {
        use futures::StreamExt as _;
        use rtdb_domain::errors::erases_not_known;
        use rtdb_erase_ledger::erase_ledger::SUBJECT_BYTES;

        let left = self.visible.erased.left_out(tables);
        if left.is_empty() { return Ok(None); }
        let handle = self.visible.remask.as_ref().ok_or_else(|| erases_not_known("this view has no reader of its ledgers"))?;
        let reads: Vec<_> = left.into_iter().map(|(issuer, position)| handle.reader.left_out_rows(issuer, position, tables)).collect();
        let mut reads = futures::stream::iter(reads).buffered(LEDGER_READS);
        let (mut rows, mut charges) = (LineageErasures::default(), Vec::new());
        while let Some(read) = reads.next().await {
            let (issuer, subjects) = read?;
            let exact = subjects.versions.values().flat_map(BTreeMap::values).map(BTreeSet::len).sum::<usize>();
            let tables_count = subjects.tables.values().map(BTreeMap::len).sum::<usize>();
            let named = snapshot_step::saturating_add_usize(tables_count, exact);
            // A named version takes a mask, a boundary and its place in the boundary.
            let slots = snapshot_step::saturating_mul_usize(named, 3);
            let charge = snapshot_step::saturating_mul_usize(slots, SUBJECT_BYTES as usize);
            charges.push(memory.reserve(charge)?);
            rows.record_boundaries(issuer, &subjects);
        }
        let rows = Arc::new(rows);
        let rows = match &self.mask_history {
            Some(history) => project_masks(history, rows),
            None => rows,
        };
        Ok(Some(LeftRows { rows, charges }))
    }

    /// This snapshot's masks with the rows of `tables` that they left in the ledger, or of every table, and what holds the
    /// memory of those rows.
    pub async fn whole_masks(
        &self, tables: Option<&BTreeSet<TableRef>>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(Arc<LineageErasures>, Option<LeftRows>)> {
        use rtdb_erase_ledger::erase_ledger::SUBJECT_BYTES;

        let Some(mut left) = self.left_rows(tables, memory).await? else { return Ok((Arc::clone(&self.visible.erased), None)) };
        // The copy is for this question alone and counts against it, beside the rows.
        let copy_charge = snapshot_step::saturating_mul_usize(self.visible.erased.subjects(), SUBJECT_BYTES as usize);
        left.charges.push(memory.reserve(copy_charge)?);
        let whole = Arc::new(self.visible.erased.with_left_rows(tables, &left.rows));
        let whole = match &self.mask_history {
            Some(history) => project_masks(history, whole),
            None => whole,
        };
        Ok((whole, Some(left)))
    }

    /// `table`'s column sketches as planning reads them: none where an erase another database of the lineage issued
    /// names the table after the last `SketchesDropped` its log folded for it.
    pub fn column_sketches(&self, table: &TableRef) -> Option<&BTreeMap<String, Vec<u8>>> {
        let meta = self.visible.table_catalog.metadata(table)?;
        let inherited = self.visible.erased.inherited_t_e(table);
        snapshot_step::usable_sketches(inherited.map(|t_e| meta.sketches_predate(t_e)), &meta.hlls)
    }

    /// The seeds this database's meta-file blooms and column sketches are hashed under.
    pub fn stats_seed(&self) -> StatsSeed { self.visible.lineage_keys.stats_seed() }

    /// The oids and keyed iids fold metadata names this snapshot's rows by.
    pub fn addresses(&self) -> crate::history::Addresses<'_> {
        crate::history::Addresses::new(self.visible.table_catalog.as_ref(), &self.visible.lineage_keys)
    }

    /// A shared view keeps its own memos. A private view can change in place
    /// but no result computed under its old visibility can follow the edit.
    fn visible_mut(&mut self) -> &mut VisibleState {
        let visible = Arc::make_mut(&mut self.visible);
        visible.memos = SnapshotMemos::default();
        visible
    }

    fn mutate_visible(&mut self, mutate: impl FnOnce(&mut VisibleState) -> Result<()>) -> Result<()> {
        let mut next = (*self.visible).clone();
        mutate(&mut next)?;
        self.visible = Arc::new(next);
        Ok(())
    }

    /// The same snapshot over another file view of its tables.
    pub fn with_trie_catalog(mut self, trie_catalog: Arc<TrieCatalog>) -> Self {
        self.visible_mut().trie_catalog = trie_catalog;
        self
    }

    /// The same snapshot over an updated table catalog registry.
    pub(crate) fn with_table_catalog(mut self, table_catalog: Arc<TableCatalog>) -> Self {
        self.visible_mut().table_catalog = table_catalog;
        self
    }

    pub fn tx_basis(&self) -> Option<TransactionKey> { self.visible.basis }

    /// Owns derived state for this immutable snapshot and its clones.
    pub fn memo<T: Any + Send + Sync>(&self, create: impl FnOnce() -> T) -> Arc<T> {
        self.visible.memos.memo(create)
    }
    /// Whether a transaction's own uncommitted writes are layered over this snapshot.
    pub fn has_overlays(&self) -> bool { !self.visible.layered.is_empty() }

    /// Whether the layers over this snapshot may lie above the cut of its root: a capped snapshot shows none that does.
    pub(crate) fn reads_past_root(&self) -> bool {
        snapshot_step::reads_past_root_state(self.has_overlays(), self.visible.caps.position.is_some())
    }

    /// Maximum number of staged/private layers stacked on any single table in this snapshot.
    #[cfg(any(test, feature = "test-support"))]
    pub fn max_layers(&self) -> usize {
        self.visible.layered.values().map(Vec::len).max().unwrap_or(0)
    }

    pub(crate) fn overlay_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a LiveTable> {
        self.visible.layers(table).map(|layer| layer.rows.as_ref()).filter(|segment| snapshot_step::overlay_has_rows(segment.row_count()))
    }

    pub(crate) fn index_overlays<'a>(&'a self, key: &'a rtdb_index::section::SectionKey)
        -> impl Iterator<Item = Option<&'a [rtdb_index::section::SignedEntry]>> + 'a
    {
        self.visible.layers(&key.table).flat_map(move |layer| layer.index_overlays(key))
    }

    pub(crate) fn admits_index_version(&self, at: u64, time: Timestamp) -> bool {
        self.visible.caps.admits(Change { position: Some(at), time: Some(time), erase: false },
            || self.visible.staged_times.contains_key(&at))
    }

    pub(crate) fn private_write_basis(&self, table: &TableRef) -> Option<TransactionKey> {
        self.visible.layers(table).next_back().filter(|layer| matches!(layer.source, LayerSource::Private))?;
        self.visible.basis
    }

    /// Whether each overlay with rows of the generation derived that projection at its decision basis.
    pub(crate) fn covers_overlay_sections(&self, key: &SectionKey) -> bool {
        self.index_overlays(key).all(|section| section.is_some())
    }

    pub(crate) fn with_expiry_floor(mut self, floor: Option<Timestamp>) -> Self {
        self.expiry_floor = floor;
        self
    }

    /// Clock for current row visibility, independent of the cap on stored versions.
    pub fn expiry_time(&self) -> Option<Timestamp> { crate::meta::clock::latest(self.expiry_floor, self.transaction_time()) }

    pub fn system_time_cap(&self) -> Option<Timestamp> { self.visible.caps.time }

    /// The time an open transaction decides at, where this is its own read and no earlier cap narrows it.
    /// It is later than the cut the read was admitted at, whether or not the transaction has written yet.
    pub fn transaction_time(&self) -> Option<Timestamp> {
        let tx = self.visible.transaction_time;
        if snapshot_step::transaction_time_visible(tx.map(|t| t.0), self.visible.caps.time.map(|t| t.0)) {
            tx
        } else {
            None
        }
    }

    pub(crate) fn with_position_cap(mut self, cap: Version) -> Self {
        let caps = self.visible.caps.lowered(cap);
        if self.visible.caps != caps {
            self.visible_mut().caps = caps;
        }
        self
    }

    /// An exact captured cut limits durable assertions; erases and this read's own overlays have separate admission.
    pub fn admits_event_position(&self, event: &rtdb_storage_encoding::time::EventHeader) -> bool {
        let position = event.position.and_then(|position| u64::try_from(position.transaction.0).ok());
        let change = Change { position, time: None, erase: event.op == rtdb_storage_encoding::time::EventOp::Erase };
        self.visible.caps.admits(change, || position.is_some_and(|position| self.visible.staged_times.contains_key(&position)))
    }

    /// Every positioned put through this position passes the cut without invoking a staged-write exception.
    /// No slot or unit attachment can mask one of this table's puts. Receipts always require their columns.
    pub fn admits_unmasked_puts_through(&self, table: &TableRef, through: u64) -> bool {
        let masks = self.lineage_erasures();
        snapshot_step::unmasked_puts(
            self.visible.caps.position.map(|cap| cap.0), through, masks.table(table).is_some(),
            !crate::erasure::unit_mask_columns(masks, table).is_empty(),
        )
    }
    pub fn with_read_floor(mut self, floor: Timestamp) -> Self {
        if self.visible.read_floor != floor {
            self.visible_mut().read_floor = floor;
        }
        self
    }

    pub(crate) fn read_floor(&self) -> Timestamp { self.visible.read_floor }

    /// The part of a system `window` that this snapshot's history holds whole: the part at or after its floor.
    /// Files can still hold versions that ended below the floor until a rewrite drops them, so a read that reached them
    /// would answer by when the rewrite ran. A window below the floor entirely is refused `rtdb/history-window`.
    pub fn readable_system_time(&self, window: rtdb_value::time::Interval) -> Result<rtdb_value::time::Interval> {
        let floor = self.visible.read_floor;
        rtdb_fold_core::temporal::basis::from_floor(floor, window)?.ok_or_else(|| super::history_window(floor))
    }

    /// Governs tables with their declared label columns at this snapshot's cut.
    pub fn with_label_columns(mut self, columns: Arc<BTreeMap<TableRef, String>>) -> Self {
        self.visible_mut().label_columns = columns;
        self
    }

    pub(crate) fn with_drops(mut self, drops: Option<TableDrops>) -> Self {
        if snapshot_step::drops_update_needed(self.visible.drops.is_some(), drops.is_some()) {
            self.visible_mut().drops = drops;
        }
        self
    }

    /// The rows of `table` that a read of this snapshot at `instant` shows.
    pub fn shown_rows(&self, table: &TableRef, instant: Timestamp) -> ShownRows {
        ShownRows::at(self.visible.drops.as_ref(), table, instant)
    }

    /// The declared scope label column of `table` at this snapshot's cut, if governed.
    pub fn label_column(&self, table: &TableRef) -> Option<&str> {
        self.visible.label_columns.get(table).map(String::as_str)
    }

    /// Validate a proposed or already installed cap against this generation.
    pub fn check_system_time_cap(&self, cap: Option<Timestamp>) -> Result<()> {
        let floor = self.visible.read_floor;
        check_time(cap, floor, self.visible.basis.map(|basis| basis.system_time)).map_err(|out| match out {
            OutOfHistory::BelowFloor => super::history_window(floor),
            OutOfHistory::PastHead => Anomaly::from_code(crate::errors::FUTURE_READ_BASIS, "Query basis exceeds the captured partition head"),
        })
    }

    /// Keeps this generation's catalog and live buffers. `None` leaves system time uncapped.
    pub fn with_system_time_cap(mut self, cap: Option<Timestamp>) -> Result<Self> {
        self.check_system_time_cap(cap)?;
        if self.visible.caps.time != cap {
            self.mutate_visible(|visible| { visible.caps.time = cap; Ok(()) })?;
        }
        Ok(self)
    }
    pub fn live(&self) -> &LiveIndex { &self.visible.durable }
    pub fn live_ref(&self) -> &Arc<LiveIndex> { &self.visible.durable }
    pub fn trie_catalog(&self) -> &TrieCatalog { &self.visible.trie_catalog }
    pub fn trie_catalog_ref(&self) -> &Arc<TrieCatalog> { &self.visible.trie_catalog }
    /// The declaration at the snapshot's pinned database head.
    pub fn primary_key(&self, table: &TableRef) -> &[String] {
        self.mask_history.as_ref().and_then(|history| history.table(table))
            .map_or(&[], |definition| definition.primary_key.as_slice())
    }

    pub fn table_catalog(&self) -> &TableCatalog { &self.visible.table_catalog }
    pub fn shared_table_catalog(&self) -> &Arc<TableCatalog> { &self.visible.table_catalog }
    /// Every side-index declaration in force in this captured snapshot.
    pub fn index_declarations(&self) -> impl Iterator<Item = &rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.visible.table_catalog.index_declarations()
    }

    /// The side-index declarations in force for `table` in this captured snapshot.
    pub fn table_index_declarations<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.visible.table_catalog.table_index_declarations(table)
    }

    /// This snapshot with `declaration` recorded in its table catalog.
    pub fn with_index_declaration(&self, declaration: rtdb_schema_vocab::index_declaration::IndexDeclaration) -> Result<Self> {
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            visible.table_catalog = Arc::new(visible.table_catalog.with_index_declaration(declaration)?);
            Ok(())
        })?;
        Ok(next)
    }

    pub fn table_entry(&self, table: &TableRef) -> Option<&TableEntry> { self.visible.table_catalog.entry(table) }
    /// The live files of `table`, for a reader of their rows, their index sections or their counts. Refuses
    /// `rtdb/erased-since-basis` as [`Self::check_patches_held`] does. A caller that only names the files asks
    /// [`Self::trie_catalog`].
    pub fn trie_entries(&self, table: &TableRef) -> Result<Vec<&CatalogTrie>> {
        let tries = self.visible.trie_catalog.current_tries(table);
        for trie in &tries { self.check_patches_held(table, trie)?; }
        Ok(tries)
    }

    /// Refuses `rtdb/erased-since-basis` where `trie` is read through the patch of an erase that the masks of this read do not
    /// hold: the patch dropped what the erase hides, and another file of the table may still show it.
    pub fn check_patches_held(&self, table: &TableRef, trie: &CatalogTrie) -> Result<()> {
        let Some(admitted) = &self.visible.admitted else { return Ok(()) };
        if trie.patched_by().iter().all(|&(issuer, position)| admitted.holds_erase_of(issuer, position)) { return Ok(()); }
        Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
            format!("A file of table {table} was patched by an erase that the masks of the read do not hold: re-open it")))
    }
    /// Compact cold archive root for `table`, if this snapshot has offloaded cold manifests.
    pub fn cold_archive(&self, table: &TableRef) -> Option<&rtdb_catalog::ColdArchiveRoot> {
        self.visible.trie_catalog.cold_archive(table)
    }
    /// Inherited [`rtdb_catalog::ForkCap`] clipping a cold manifest or cold run admitted at or before `through`.
    pub fn inherited_cold_cap(&self, table: &TableRef, through: Version) -> Option<rtdb_catalog::ForkCap> {
        self.mask_history.as_ref().and_then(|meta| meta.inherited_file_cap(table, through))
    }
    /// The files of `table` that may hold rows of a position in `(after, upper]`, the one starting lowest first, so a
    /// change feed from an old position reads no file that ends before it.
    pub fn trie_entries_covering(&self, table: &TableRef, after: Version, upper: Version) -> Result<Vec<&CatalogTrie>> {
        let mut tries = self.trie_entries(table)?;
        rtdb_storage_encoding::rows::keep(&mut tries, |trie| trie.covers(after, upper));
        tries.sort_by_key(|trie| (trie.first.unwrap_or(Version(0)), trie.key.through()));
        Ok(tries)
    }
    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.table_names().cloned().collect()
    }
    /// Borrows each table identity source. A name can occur in more than one source.
    pub fn table_names(&self) -> impl Iterator<Item = &TableRef> {
        self.visible.table_catalog.tables().keys().chain(self.visible.durable.table_names())
            .chain(self.visible.layered.keys())
    }
    /// Tests this snapshot's table names without allocating, including empty declarations and superseded live tables.
    pub fn contains_table(&self, table: &TableRef) -> bool {
        self.visible.contains_table(table)
    }
    /// Conservative allocation allowance for enumerating and merging this snapshot's table schemas.
    /// It borrows the schema sources and allocates nothing; event buffers and HLLs are excluded.
    pub fn schema_allocation_bound(&self, database: &str) -> Result<usize> {
        let catalog = self.visible.table_catalog.tables().iter().map(|(table, metadata)| (table, &metadata.column_types));
        let applied = self.visible.durable.table_names()
            .flat_map(|table| self.visible.applied_segments(table).map(move |live| (table, live.column_types())));
        let overlays = self.visible.layered.iter().flat_map(|(table, segments)| {
            segments.iter().map(move |layer| (table, layer.rows.column_types()))
        });
        schema_sources_bound(database, catalog.chain(applied).chain(overlays))
    }
    /// Bounds the schema merge for just one table in this snapshot.
    pub fn table_schema_allocation_bound(&self, database: &str, table: &TableRef) -> Result<usize> {
        let catalog = self.visible.table_catalog.metadata(table).map(|metadata| &metadata.column_types);
        let live = self.visible.applied_segments(table)
            .chain(self.visible.layers(table).map(|layer| &layer.rows))
            .map(|segment| segment.column_types());
        schema_sources_bound(database, catalog.into_iter().chain(live).map(|types| (table, types)))
    }
    pub fn column_names(&self, table: &TableRef) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        if let Some(metadata) = self.visible.table_catalog.metadata(table) { names.extend(metadata.column_types.keys().cloned()); }
        for durable in self.visible.applied_segments(table) { names.extend(durable.column_types().keys().cloned()); }
        for layer in self.visible.layers(table) { names.extend(layer.rows.column_types().keys().cloned()); }
        names
    }

    /// Whether some version of `table` may carry a lifetime. SQL and document writes refuse a
    /// column named `_expires`, and an ordinary transaction stores only a timestamp there, so its presence is a lifetime.
    pub fn may_expire(&self, table: &TableRef) -> bool {
        let expires = rtdb_schema::model::EXPIRES;
        self.visible.table_catalog.metadata(table).is_some_and(|metadata| metadata.column_types.contains_key(expires))
            || self.iter_segments(table).any(|segment| segment.column_types().contains_key(expires))
    }

    /// Borrows segments from newest to oldest; the live index holds only rows above the catalog's flushed cut.
    pub fn iter_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> {
        let overlays = self.visible.layers(table).rev().map(|layer| &layer.rows);
        overlays.chain(self.visible.applied_segments(table))
    }

    /// Counts all events admitted for this relation, including live and staged
    /// events. A flush transfers those events into the catalog's cumulative count.
    #[cfg(test)]
    pub fn relation_event_frontier(&self, table: &TableRef) -> Result<i64> {
        let durable = self.visible.table_catalog.metadata(table).map_or(0, |metadata| metadata.row_count);
        if durable < 0 { return Err(Anomaly::from_code(crate::errors::RELATION_FRONTIER, "Invalid durable relation event frontier")); }
        self.iter_segments(table).try_fold(durable, |count, segment| {
            count.checked_add(i64::from(segment.row_count())).ok_or_else(|| {
                Anomaly::from_code(crate::errors::RELATION_FRONTIER, "Relation event frontier overflow")
            })
        })
    }


    /// Newer delta segments precede older ones, preserving operation order at equal system times.
    pub fn segments(&self, table: &TableRef) -> Vec<Arc<LiveTable>> { self.iter_segments(table).cloned().collect() }

    /// Confirms that every put in this table's captured scan inputs uses the IID derived from its document ID.
    /// A serving trie, a mismatched ID, or an unverified live segment leaves the relationship unproved.
    pub fn has_canonical_entity_iids(&self, table: &TableRef) -> bool {
        let iids = self.iids(table);
        let has_tries = self.visible.trie_catalog.has_current_tries(table);
        let all_canonical = !has_tries && self.iter_segments(table).all(|segment| segment.has_canonical_entity_iids(&iids));
        snapshot_step::canonical_iids_eligible(has_tries, all_canonical)
    }

    /// Whether every row of `table` in this snapshot is keyed by its home `TableIids`:
    /// live segments are verified directly, and persisted tries inherit the table's `PlacementClass::Home` keying.
    pub fn has_home_entity_iids(&self, table: &TableRef) -> bool {
        if *self.placement(table) != rtdb_storage_encoding::id::PlacementClass::Home {
            return false;
        }
        let iids = self.iids(table);
        self.iter_segments(table).all(|segment| segment.has_canonical_entity_iids(&iids))
    }

    pub fn declared_columns(&self, table: &TableRef) -> StructFields<LogicalType> {
        let mut declarations = StructFields::new();
        for source in self.column_declarations(table) {
            rtdb_schema_vocab::relation_types::add_declarations(&mut declarations, source);
        }
        declarations
    }

    pub fn declared_table_schema_allocation_bound(&self, database: &str, table: &TableRef) -> Result<usize> {
        schema_sources_bound(database, self.column_declarations(table).map(|types| (table, types)))
    }

    fn column_declarations<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a StructFields<LogicalType>> {
        self.visible.table_catalog.metadata(table).map(|metadata| &metadata.declared_columns).into_iter()
            .chain(self.visible.applied_segments(table).map(|live| live.declared_columns()))
    }

    /// A table's column types: the table catalog's joined with each live segment's.
    pub fn column_types(&self, table: &TableRef) -> StructFields<LogicalType> {
        let catalog = self.visible.table_catalog.metadata(table).map(|stored| &stored.column_types);
        let live = self.visible.applied_segments(table).chain(self.visible.layers(table).map(|layer| &layer.rows));
        snapshot_columns(catalog, live.map(|segment| segment.column_types()))
    }
    pub fn column_types_for(&self, table: &TableRef, columns: impl IntoIterator<Item = String>) -> StructFields<LogicalType> {
        let sources: Vec<_> = self.visible.applied_segments(table).chain(self.visible.layers(table).map(|layer| &layer.rows))
            .map(|segment| segment.column_types()).collect();
        let absent: Vec<_> = sources.iter().map(|types| absent_type(types)).collect();
        columns.into_iter().map(|name| {
            let mut ty = self.visible.table_catalog.contributed_type(table, &name);
            for (types, absent) in sources.iter().zip(&absent) { ty = ty.join(types.get(&name).unwrap_or(absent)); }
            (name, ty)
        }).collect()
    }

    /// Refuses a write after which some table's columns fit no page. A flush lays a whole live table out under the join of its
    /// rows' types, and a compaction lays out what several flushes wrote, so types that each transaction could write alone can
    /// join to a layout neither can write. Refused here, before its record is appended, such a write leaves the table as it
    /// was; accepted, every later flush of the table would fail.
    pub fn require_page_layout(&self, write: &StagedWrite, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Result<()> {
        for (table, written) in write.tables() {
            let types = written.column_types();
            let mut held = self.visible.table_catalog.metadata(table).map(|metadata| &metadata.column_types).into_iter()
                .chain(self.visible.applied_segments(table).chain(self.visible.layers(table).map(|layer| &layer.rows))
                    .map(|segment| segment.column_types()));
            if held.any(|held| absorbs_column_types(held, types)) { continue; }
            rtdb_format::batch::require_event_layout(&merge_column_types(&self.column_types(table), types), memory)?;
        }
        Ok(())
    }

    /// Layers a transaction's own segments over this snapshot, as staging its whole write would.
    pub fn with_transaction_segments(&self, tx_key: rtdb_storage_encoding::position::TransactionKey, segments: &std::collections::BTreeMap<TableRef, Arc<LiveTable>>) -> Result<Self> {
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            for (table, segment) in segments {
                visible.layered.entry(table.clone()).or_default().push(LayeredTable { rows: Arc::clone(segment), source: LayerSource::Private });
            }
            if segments.keys().any(|table| visible.table_catalog.entry(table).is_none()) {
                visible.table_catalog = Arc::new(visible.table_catalog.with_entries_for(segments.keys().cloned())?);
            }
            if let Some(Version(position)) = tx_key.version() {
                visible.staged_times.insert(position, tx_key.system_time);
            }
            visible.basis = Some(tx_key);
            visible.caps.time = Some(tx_key.system_time);
            visible.transaction_time = Some(tx_key.system_time);
            Ok(())
        })?;
        Ok(next)
    }

    /// This snapshot with `write`, a committed transaction's, applied to its durable live index, where a flush cut
    /// finds and freezes it; [`Self::with_staged`] only layers a decided write over the durable head.
    pub fn with_applied(&self, write: &StagedWrite) -> Result<Self> { self.with_applied_group(&[write]) }

    fn check_write_predecessors(mut expected: Option<TransactionKey>, writes: &[&StagedWrite]) -> bool {
        for write in writes {
            if !same_tx_basis(write.predecessor(), expected) {
                return false;
            }
            expected = Some(write.tx_key());
        }
        true
    }

    fn register_writes_in_catalog(table_catalog: &mut Arc<TableCatalog>, writes: &[&StagedWrite]) -> Result<()> {
        let mut catalog_owned: Option<TableCatalog> = None;
        for write in writes {
            let catalog_ref = match catalog_owned.as_ref() {
                Some(owned) => owned,
                None => table_catalog.as_ref(),
            };
            if write.registers_tables(catalog_ref) {
                catalog_owned = Some(write.register_tables(catalog_ref)?);
            }
        }
        if let Some(catalog) = catalog_owned {
            *table_catalog = Arc::new(catalog);
        }
        Ok(())
    }

    /// This snapshot with `built` as the live sections of `key` ([`LiveIndex::with_sections`]).
    pub(crate) fn with_live_sections(
        &self, key: &rtdb_index::section::SectionKey, cut: u64, built: Vec<Option<rtdb_index::section::HeadSection>>,
    ) -> Result<Self> {
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            visible.durable = Arc::new(visible.durable.with_sections(key, cut, built));
            Ok(())
        })?;
        Ok(next)
    }

    /// This snapshot with a contiguous group of committed transactions applied to its durable live index in one step.
    pub fn with_applied_group(&self, writes: &[&StagedWrite]) -> Result<Self> {
        let Some(last) = writes.last() else { return Ok(self.clone()) };
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            // A record changes the rows, the registry, the basis and the time cap. The files, the masks and the bounds of one read
            // stand, and no overlay does. `HeadState::new` projects the masks and the archives from the metadata.
            let VisibleState {
                durable, table_catalog, basis, caps, layered,
                trie_catalog: _, staged_times: _, transaction_time: _, read_floor: _, lineage_keys: _, erased: _, admitted: _,
                label_columns: _, drops: _, remask: _, memos: _, looked_up: _,
            } = visible;
            let chained = Self::check_write_predecessors(*basis, writes);
            match snapshot_step::applied_group_gate(layered.is_empty(), chained) {
                snapshot_step::AppliedGroupGate::HasStagedOverlay =>
                    return Err(Anomaly::from_code(crate::errors::OVERLAY_ORDER, "A committed write applies under no staged overlay")),
                snapshot_step::AppliedGroupGate::BasisMismatch =>
                    return Err(Anomaly::from_code(crate::errors::OVERLAY_ORDER, "A committed write does not follow the snapshot basis")),
                snapshot_step::AppliedGroupGate::Admit => {}
            }
            *durable = Arc::new(durable.apply_group(writes)?);
            Self::register_writes_in_catalog(table_catalog, writes)?;
            // The clock that ordered the writes gives the basis, so the two cannot part.
            *basis = durable.latest_completed_tx();
            caps.time = Some(last.tx_key().system_time);
            Ok(())
        })?;
        Ok(next)
    }

    /// This snapshot with `placements`, the placement classes a global record of home's stream declared (SHARD-v1 V6,
    /// §7), folded into its table catalog: each table is registered, as the write that declared it registered it on
    /// home, and placed by its class. Its basis and its rows are unchanged: a shard other than home folds the record
    /// at home's version without taking that version into its own stream.
    pub fn with_declared_placements(&self, placements: &BTreeMap<TableRef, rtdb_storage_encoding::id::PlacementClass>) -> Result<Self> {
        let mut next = self.clone();
        if placements.is_empty() { return Ok(next); }
        next.mutate_visible(|visible| {
            let mut catalog = visible.table_catalog.with_entries_for(placements.keys().cloned())?;
            for (table, class) in placements { catalog.hold_placement(table, class)?; }
            visible.table_catalog = Arc::new(catalog);
            Ok(())
        })?;
        Ok(next)
    }

    /// This snapshot with side-index declaration changes (`Some` = declare/update, `None` = drop) applied to its table catalog
    /// one after another.
    pub fn with_index_changes(
        &self,
        changes: &[((TableRef, String), Option<rtdb_schema_vocab::index_declaration::IndexDeclaration>)],
    ) -> Result<Self> {
        let mut next = self.clone();
        if changes.is_empty() { return Ok(next); }
        next.mutate_visible(|visible| {
            let mut catalog = (*visible.table_catalog).clone();
            for ((table, name), change) in changes {
                catalog = match change {
                    Some(declaration) => catalog.with_index_declaration(declaration.clone())?,
                    None => catalog.without_index_declaration(table, name),
                };
            }
            visible.table_catalog = Arc::new(catalog);
            Ok(())
        })?;
        Ok(next)
    }

    pub(crate) fn staged_batch(&self, pos: u64) -> Option<(u64, Timestamp)> {
        self.visible.staged_times.range(..=pos).next_back().map(|(&position, &time)| (position, time))
    }

    fn record_staged_write_meta(visible: &mut VisibleState, write: &StagedWrite) -> Result<TransactionKey> {
        if !same_tx_basis(write.predecessor(), visible.basis) {
            return Err(Anomaly::from_code(crate::errors::OVERLAY_ORDER, "Staged overlay does not follow the snapshot basis"));
        }
        if write.registers_tables(&visible.table_catalog) {
            visible.table_catalog = Arc::new(write.register_tables(&visible.table_catalog)?);
        }
        let tx = write.tx_key();
        let position = u64::try_from(tx.tx_id.0)
            .map_err(|error| Anomaly::from_code(crate::errors::QUERY_BASIS, error.to_string()))?;
        visible.staged_times.insert(position, tx.system_time);
        visible.basis = Some(tx);
        visible.caps.time = Some(tx.system_time);
        Ok(tx)
    }

    fn stage_single_write(visible: &mut VisibleState, write: &Arc<StagedWrite>) -> Result<()> {
        if !same_tx_basis(write.predecessor(), visible.basis) {
            return Err(Anomaly::from_code(crate::errors::OVERLAY_ORDER, "Staged overlay does not follow the snapshot basis"));
        }
        let source = LayerSource::Staged(Arc::from([Arc::clone(write)]));
        for (table, segment) in write.staged_segments()? {
            visible.layered.entry(table.clone()).or_default().push(LayeredTable {
                rows: Arc::clone(segment),
                source: source.clone(),
            });
        }
        Self::record_staged_write_meta(visible, write)?;
        Ok(())
    }

    fn stage_coalesced_writes(visible: &mut VisibleState, staged: &[Arc<StagedWrite>]) -> Result<()> {
        // Coalesce multi-write staged suffixes into one LiveTable per touched table,
        // eliminating O(W) trie builds on publish and O(W) layer scans on prefetch.
        let mut by_table: BTreeMap<&TableRef, (Vec<(&crate::live::TableWrite, Timestamp)>, Vec<Arc<StagedWrite>>)> = BTreeMap::new();
        for write in staged {
            let tx = Self::record_staged_write_meta(visible, write)?;
            for (table, table_write) in write.tables() {
                let entry = by_table.entry(table).or_default();
                entry.0.push((table_write, tx.system_time));
                entry.1.push(Arc::clone(write));
            }
        }
        for (table, (table_writes, source_writes)) in by_table {
            let coalesced = LiveTable::new(table.clone(), rtdb_format::trie::TrieConfig::default())
                .append_group(&table_writes, false)?;
            visible.layered.entry(table.clone()).or_default().push(LayeredTable {
                rows: Arc::new(coalesced),
                source: LayerSource::Staged(Arc::from(source_writes)),
            });
        }
        Ok(())
    }

    pub fn with_staged(&self, staged: &[Arc<StagedWrite>]) -> Result<Self> {
        let mut next = self.clone();
        match (snapshot_step::staged_shape(staged.len()), staged) {
            (snapshot_step::StagedShape::Empty, _) => Ok(next),
            (snapshot_step::StagedShape::Single, [write]) => {
                next.mutate_visible(|visible| Self::stage_single_write(visible, write))?;
                Ok(next)
            }
            _ => {
                next.mutate_visible(|visible| Self::stage_coalesced_writes(visible, staged))?;
                Ok(next)
            }
        }
    }
}


impl TransactionBase for Snapshot {
    fn tx_basis(&self) -> Option<TransactionKey> { self.tx_basis() }
    fn lineage_keys(&self) -> &LineageKeys { self.lineage_keys() }
    fn contains_table(&self, table: &TableRef) -> bool { self.contains_table(table) }
    fn existing_table(&self, table: &TableRef) -> Option<&LiveTable> {
        self.visible.layered.get(table).and_then(|v| v.last()).map(|layer| layer.rows.as_ref())
            .or_else(|| self.visible.durable.latest_table(table))
    }
    fn placement(&self, table: &TableRef) -> rtdb_storage_encoding::id::PlacementClass { self.placement(table).clone() }

    fn with_transaction_segments(
        &self, key: TransactionKey, segments: &BTreeMap<TableRef, Arc<LiveTable>>,
    ) -> Result<Self> {
        self.with_transaction_segments(key, segments)
    }

    fn with_transaction_placements(&self, placements: &BTreeMap<TableRef, rtdb_storage_encoding::id::PlacementClass>) -> Result<Self> {
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            let mut catalog = (*visible.table_catalog).clone();
            for (table, class) in placements { catalog.hold_placement(table, class)?; }
            visible.table_catalog = Arc::new(catalog);
            Ok(())
        })?;
        Ok(next)
    }

    fn find_index_declaration(&self, name: &str) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> {
        self.index_declarations().find(|decl| decl.name == name).cloned()
    }

    fn with_transaction_index_changes(
        &self,
        changes: &[((TableRef, String), Option<rtdb_schema_vocab::index_declaration::IndexDeclaration>)],
    ) -> Result<Self> {
        self.with_index_changes(changes)
    }

    fn live_batch_hint(&self, table: &TableRef) -> Option<Arc<crate::live::IndexBatch>> {
        self.live().tables().get(table)?.latest_batch().cloned()
    }
}

/// Fold live segments in visibility order and sort names only once. A column first seen in a later layer inherits the
/// absence contributed by preceding layers. The catalog alone keeps its stored encodings, while even the first live
/// segment joins against the missing catalog's bottom type.
fn snapshot_columns<'a>(
    catalog: Option<&StructFields<LogicalType>>, mut live: impl Iterator<Item = &'a StructFields<LogicalType>>,
) -> StructFields<LogicalType> {
    let (mut columns, mut absent) = match (catalog, live.next()) {
        (None, None) => return StructFields::new(),
        (Some(stored), None) => {
            let types = stored.iter().map(|(name, ty)| (name.clone(), ty.clone())).collect();
            (types, absent_type(stored))
        }
        (None, Some(first)) => {
            let types = first.iter().map(|(name, ty)| (name.clone(), ty.unencoded())).collect();
            (types, absent_type(first))
        }
        (Some(stored), Some(first)) => {
            let types = merge_column_types(stored, first);
            (types, absent_type(stored).join(&absent_type(first)))
        }
    };
    for source in live {
        let missing = absent_type(source);
        if columns.len() == source.len() && columns.keys().eq(source.keys()) {
            for (ty, next) in columns.values_mut().zip(source.values()) { *ty = ty.join(next); }
        } else {
            for (name, ty) in columns.iter_mut() {
                *ty = ty.join(source.get(name).unwrap_or(&missing));
            }
            for (name, ty) in source {
                if !columns.contains_key(name) { columns.insert(name.clone(), absent.join(ty)); }
            }
        }
        absent = absent.join(&missing);
    }
    columns.sort_unstable_keys();
    columns
}

#[cfg(test)]
#[test]
fn snapshot_columns_preserve_stored_encodings_and_join_absence_in_layer_order() {
    use rtdb_storage_encoding::logical::{RunEndWidth, ScalarType};

    let number = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let encoded = number.clone().run_end_encoded(RunEndWidth::I16).unwrap();
    let stored = StructFields::from([("z".into(), encoded.clone()), ("b".into(), text.clone())]);
    let catalog = snapshot_columns(Some(&stored), std::iter::empty());
    assert_eq!(catalog.keys().map(String::as_str).collect::<Vec<_>>(), ["b", "z"]);
    assert_eq!(catalog["z"], encoded);
    assert_eq!(snapshot_columns(None, [&stored].into_iter())["z"], number);

    let empty = StructFields::from([("x".into(), LogicalType::Nothing)]);
    let live = StructFields::from([("z".into(), text.clone()), ("b".into(), number.clone())]);
    let overlay = StructFields::from([("a".into(), number.clone()), ("z".into(), number.clone())]);
    let from_empty = snapshot_columns(Some(&empty), [&overlay].into_iter());
    assert_eq!(from_empty["a"], number);
    assert_eq!(from_empty["x"], LogicalType::Null);
    let empty_live = snapshot_columns(Some(&empty), [&empty, &overlay].into_iter());
    assert_eq!(empty_live["a"], number);
    let from_both = snapshot_columns(Some(&empty), [&live, &overlay].into_iter());
    assert_eq!(from_both["a"], number.clone().maybe());
    let all = snapshot_columns(Some(&stored), [&live, &overlay].into_iter());
    assert_eq!(all.keys().map(String::as_str).collect::<Vec<_>>(), ["a", "b", "z"]);
    assert_eq!(all["a"], number.clone().maybe());
    assert_eq!(all["b"], text.join(&number).join(&LogicalType::Null));
    assert_eq!(all["z"].legs().into_iter().collect::<Vec<_>>(), [number, text]);
}

fn schema_sources_bound<'a>(
    database: &str,
    sources: impl Iterator<Item = (&'a TableRef, &'a StructFields<LogicalType>)>,
) -> Result<usize> {
    let overflow = || Anomaly::from_code(crate::errors::SCHEMA_SIZE, "Schema allocation bound exceeds addressable memory");
    let mut bytes = ByteSum::of(4096);
    for (table, types) in sources {
        bytes = bytes.plus(database.len()).plus(table.schema.len()).plus(table.table.len()).plus(1024);
        for (name, ty) in types {
            bytes = bytes.plus(name.len()).plus(512).plus(ty.retained_bytes()?);
        }
    }
    bytes.times(16).get().ok_or_else(overflow)
}

#[cfg(test)]
#[test]
fn overlay_coverage_keeps_unpositioned_rows_and_the_generation_boundary() {
    use snapshot_step::{overlay_has_rows, staged_write_applies_to_section as applies};

    assert!(!overlay_has_rows(0));
    assert!(overlay_has_rows(1));
    assert!(!applies(None, None, 4));
    assert!(!applies(Some(0), Some(4), 4));
    assert!(!applies(Some(1), Some(3), 4));
    assert!(applies(Some(1), Some(4), 4));
    assert!(applies(Some(1), Some(5), 4));
    assert!(applies(Some(1), None, u64::MAX));
}

#[cfg(test)]
#[test]
fn hiding_a_transaction_preserves_the_expiry_floor() {
    let tx = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(10) };
    let snapshot = Snapshot::new(
        Arc::new(TrieCatalog::default()),
        Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())),
        rtdb_keys::memory::lineage_keys(),
    );
    assert_eq!(snapshot.expiry_time(), None);
    let own = snapshot.with_transaction_segments(tx, &BTreeMap::new()).unwrap();
    assert_eq!(own.clone().with_expiry_floor(Some(Timestamp(12))).expiry_time(), Some(Timestamp(12)));
    let own = own.with_expiry_floor(Some(Timestamp(8)));
    assert_eq!(own.expiry_time(), Some(Timestamp(10)));
    assert_eq!(own.with_system_time_cap(Some(Timestamp(9))).unwrap().expiry_time(), Some(Timestamp(8)));
}

#[cfg(test)]
#[test]
fn visibility_changes_reuse_private_views_and_detach_shared_memos() {
    #[derive(Default)]
    struct Memo;
    let snapshot = Snapshot::new(
        Arc::default(), Arc::default(), Arc::new(LiveIndex::new(None, Default::default())),
        rtdb_keys::memory::lineage_keys(),
    );
    let shared = snapshot.clone();
    let original = shared.memo(Memo::default);
    let next = snapshot.with_read_floor(Timestamp(10));
    assert!(!Arc::ptr_eq(&next.visible, &shared.visible));
    let memo = next.memo(Memo::default);
    assert!(!Arc::ptr_eq(&memo, &original));
    let address = Arc::as_ptr(&next.visible);
    let next = next.with_read_floor(Timestamp(20));
    assert_eq!(Arc::as_ptr(&next.visible), address);
    assert!(!Arc::ptr_eq(&memo, &next.memo(Memo::default)));
    assert!(Arc::ptr_eq(&original, &shared.memo(Memo::default)));
    assert_eq!(next.read_floor(), Timestamp(20));
}

#[cfg(test)]
#[test]
fn ordered_index_snapshot_memos_follow_the_captured_basis() {
    #[derive(Default)]
    struct Memo;
    let transaction = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(10) };
    let live = LiveIndex::new(Some(transaction), rtdb_format::trie::TrieConfig::default());
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let memo = snapshot.memo(Memo::default);
    assert!(Arc::ptr_eq(&memo, &snapshot.clone().memo(Memo::default)));
    assert!(Arc::ptr_eq(&memo, &snapshot.clone().with_system_time_cap(Some(Timestamp(10))).unwrap().memo(Memo::default)));
    assert!(!Arc::ptr_eq(&memo, &snapshot.clone().with_system_time_cap(Some(Timestamp(9))).unwrap().memo(Memo::default)));
    assert!(!Arc::ptr_eq(&memo, &snapshot.with_transaction_segments(transaction, &BTreeMap::new()).unwrap().memo(Memo::default)));
    assert!(!Arc::ptr_eq(&memo, &snapshot.with_system_time_cap(Some(Timestamp(9))).unwrap().memo(Memo::default)));
}

#[cfg(test)]
#[test]
fn with_staged_coalesced_matches_sequential_staging() {
    use crate::live::{IndexBatch, TableWrite};
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_storage_encoding::{id::Iid, position::TxId};
    use {rtdb_storage_encoding::{logical::ScalarType, value::Value}, rtdb_value::time::Interval};

    let memory = rtdb_budget::memory::MemoryBudget::new(8 << 20);
    let table = TableRef::new("app", "items");
    let live = LiveIndex::new(None, rtdb_format::trie::TrieConfig::default());
    let base = Snapshot::new(
        Arc::new(TrieCatalog::default()),
        Arc::new(TableCatalog::default()),
        Arc::new(live),
        rtdb_keys::memory::lineage_keys(),
    );
    let types = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::Binary))]);
    let mut writes = Vec::new();
    let mut prev = None;
    for pos in 1..=6u64 {
        let tx_key = TransactionKey { tx_id: TxId(pos as i64), system_time: Timestamp(pos as i64 * 10) };
        let event = StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([pos as u8; 16]),
            system_from: tx_key.system_time,
            valid_time: Interval::new(Timestamp(0), Timestamp(i64::MAX)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![pos as u8]))])),
            recency: None,
        };
        let batch = IndexBatch::copy_events(&[event], &types, &memory).unwrap();
        let mut tables = BTreeMap::new();
        tables.insert(table.clone(), TableWrite::new(types.clone(), Some(batch)));
        writes.push(Arc::new(StagedWrite::new(tx_key, prev, tables).unwrap()));
        prev = Some(tx_key);
    }

    let first = writes[0].tx_key();
    let second = [writes[1].as_ref()];
    assert!(Snapshot::check_write_predecessors(Some(first), &second));
    assert!(!Snapshot::check_write_predecessors(Some(TransactionKey { system_time: Timestamp(11), ..first }), &second));
    assert!(!Snapshot::check_write_predecessors(Some(TransactionKey { tx_id: TxId(0), ..first }), &second));
    let coalesced = base.with_staged(&writes).unwrap();
    assert_eq!(coalesced.max_layers(), 1, "multi-write with_staged coalesces into one LiveTable layer");
    let mut sequential = base.clone();
    for w in &writes {
        sequential = sequential.with_staged(std::slice::from_ref(w)).unwrap();
    }
    assert_eq!(sequential.max_layers(), 6);
    assert_eq!(coalesced.tx_basis(), sequential.tx_basis());
    assert_eq!(coalesced.relation_event_frontier(&table).unwrap(), sequential.relation_event_frontier(&table).unwrap());
    for pos in 1..=6u8 {
        let iid = Iid([pos; 16]);
        let c_headers: Vec<_> = coalesced.iter_segments(&table)
            .flat_map(|seg| seg.iid_headers(iid).unwrap().collect::<Vec<_>>())
            .collect();
        let s_headers: Vec<_> = sequential.iter_segments(&table)
            .flat_map(|seg| seg.iid_headers(iid).unwrap().collect::<Vec<_>>())
            .collect();
        assert_eq!(c_headers, s_headers, "row visibility mismatch for iid {pos}");
    }
}

fn project_masks(history: &DbHead, masks: Arc<LineageErasures>) -> Arc<LineageErasures> {
    let projected = match history.source_erasures(&masks) {
        Cow::Borrowed(_) => None,
        Cow::Owned(projected) => Some(Arc::new(projected)),
    };
    projected.unwrap_or(masks)
}

impl crate::live::TransactionBuffer<Snapshot> {
    pub fn primary_key(&self, table: &TableRef) -> &[String] {
        self.sql_tables.iter().rfind(|created| crate::live::transaction::transaction_step::declares_table(
            &created.table.schema, &created.table.table, &table.schema, &table.table,
        ))
            .map_or_else(|| self.base.primary_key(table), |created| created.primary_key.as_slice())
    }
}
