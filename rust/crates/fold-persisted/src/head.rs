pub mod settlement;

use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::trie::TrieConfig;
use rtdb_bounds::bound;
use {
    rtdb_storage_encoding::{coord::Version, coord::Cut as Basis, position::{TransactionKey, TxId}},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_keys::lineage::LineageKeys,
    rtdb_storage_encoding::object::ObjectRef,
    rtdb_storage_encoding::coord::SpaceId,
};

use rtdb_catalog::{CatalogTrie, TrieCatalog};
use crate::snapshot::Snapshot;
use crate::catalog_image::{BoundedCatalog, PageCache, TableTries};
use rtdb_catalog::CatalogEvent;
use crate::catalog_image::CatalogRefusal;
use crate::live::LiveIndex;
use crate::live::coverage::{Coverage, Extent, decide, table_leaving};
use crate::basis_head::{AppliedBasis, BasisHead};
use rtdb_catalog::TableCatalog;
use rtdb_storage_encoding::coord::{DatabaseId, TimedCut as Cut};
use crate::{history::DbHead, meta::HeadLimits};
use crate::history::Restore;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_input;
mod frontier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod head_step;
mod rewritten;
mod row_lookup;
mod sketches;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail_sketches;

pub use rewritten::Rewritten;
pub use row_lookup::{ErasedRow, MaskedEvidence, RowEvidence, RowLookup, StoredKeptGroups};

use sketches::PublishedSketches;
use tail_sketches::{TailSketches, tail_sketches};

/// The census that a capped birth begins with.
#[derive(Clone, Debug)]
pub struct BirthCensus {
    pub census: crate::census::CensusFold,
    /// The rows that the parent erased after the cut and whose image is gone, in tables with a total that keeps their count.
    pub gone: u64,
}

/// Everything a writer decides against at its head: the installed rows, which are the live index over the current
/// catalog and the catalog itself, beside the bounded non-row metadata at the same cut.
///
/// The snapshot's file view holds only the tables whose catalog leaves are resident: a read or decision first calls
/// [`HeadState::make_resident`] for the tables it touches, so writer memory stays bounded by the page cache.
///
/// Its applied basis never names a position below the row cut of its metadata ([`AppliedBasis`]): every replacement
/// of the metadata goes through this type's constructors, which carry the basis onto the new row cut.
#[derive(Debug)]
pub struct HeadState {
    rows: Arc<IndexRows>,
    pub meta: HeadMeta,
    basis: AppliedBasis,
}

impl Clone for HeadState {
    fn clone(&self) -> Self {
        Self { rows: Arc::clone(&self.rows), meta: HeadMeta(Arc::clone(&self.meta.0)), basis: self.basis }
    }
}

/// A head's bounded metadata: readable as the shared [`DbHead`] it holds, but formed only by [`HeadState`], so no caller
/// can replace it without carrying the applied basis onto its row cut.
pub struct HeadMeta(Arc<DbHead>);

impl std::ops::Deref for HeadMeta {
    type Target = Arc<DbHead>;
    fn deref(&self) -> &Arc<DbHead> { &self.0 }
}

impl std::fmt::Debug for HeadMeta {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.0.fmt(formatter) }
}

/// The rows an installed head reads: the live index over the resident files of its folded catalog, and that catalog.
/// They sit beside the head's registers, never inside them, and are shared by `Arc` between generations that do not
/// change them.
#[derive(Clone, Debug)]
pub struct IndexRows {
    snapshot: Snapshot,
    catalog: Arc<BoundedCatalog>,
}

impl IndexRows {
    pub fn new(mut snapshot: Snapshot, catalog: Arc<BoundedCatalog>) -> Self {
        snapshot.cold_successors = Arc::clone(catalog.successors());
        Self { snapshot, catalog }
    }

    /// The live index over the resident files of [`IndexRows::catalog`].
    pub fn snapshot(&self) -> &Snapshot { &self.snapshot }

    /// The folded catalog whose resident leaves [`IndexRows::snapshot`] reads.
    pub fn catalog(&self) -> &Arc<BoundedCatalog> { &self.catalog }

    pub fn into_snapshot(self) -> Snapshot { self.snapshot }
}

#[cfg(test)]
#[derive(Debug)]
pub enum CatalogApplyOutcome {
    Applied(HeadState),
    Unchanged(CatalogRefusal),
}

impl HeadState {
    /// The head reading `snapshot` over `catalog` under `meta`.
    pub fn new(snapshot: Snapshot, catalog: Arc<BoundedCatalog>, meta: Arc<DbHead>) -> Self {
        let basis = AppliedBasis::at_row(meta.head().basis.version());
        let snapshot = attach_cold_archives(snapshot, &meta);
        Self { rows: Arc::new(IndexRows::new(snapshot.with_erase_history(&meta), catalog)), meta: HeadMeta(meta), basis }
    }

    /// Returns `table`'s compact cold archive root from this head's metadata, if non-empty.
    pub fn cold_archive(&self, table: &TableRef) -> Option<&rtdb_catalog::ColdArchiveRoot> {
        self.meta.cold_archive(table)
    }

    /// Check the cap and archive premises against the actual predecessor, including after redecision. No cap holds a run that
    /// enters the archive (`ForkCap::of_file` answers none): what its caps hide is gone from it, and its recorded bounds
    /// count that. A later cap holds every archived manifest whole (`ColdArchiveIndex::lies_under`). A read
    /// may skip a manifest by the caps of its newest run only because of both (Verus area `cold_skip`).
    pub fn check_cold_archive(&self, cold: &rtdb_catalog::ColdReplacement) -> Result<()> {
        if !head_step::cold_archive_precheck_valid(
            self.meta.cold_manifest_keys().contains(&cold.summary.manifest_key),
            self.meta.restored_after(cold.root.frontier.0),
        ) {
            return Err(Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST, "Cold replacement predates restore or reuses a manifest"));
        }
        for entry in &cold.manifest.entries {
            let source = entry.source.as_ref().ok_or_else(|| Anomaly::from_code(
                rtdb_catalog::errors::COLD_MANIFEST, "Cold input lacks its predecessor"))?;
            let inherited = source.producer != self.catalog().database_id();
            let judged_at = Version(cold_input::judged_at(inherited, entry.trie_key.through().0, source.admitted.0));
            let capped = self.meta.inherited_file_cap(&cold.table, judged_at).is_some();
            if !cold_input::enters(capped, self.meta.fork_edge().is_some(), source.admitted.0) {
                return Err(Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST, "Cold replacement would lose an inherited cap"));
            }
        }
        Ok(())
    }

    /// Check that a cold manifest's successor replaces a manifest this head's archive holds, exactly as its summary
    /// records it, planned at or after the last restore. Its runs keep their coordinates in the archive, so every cap reads
    /// them as before (S5 in `spec/index.allium`): nothing else of the head constrains it.
    pub fn check_cold_successor(&self, cold: &rtdb_catalog::ColdSuccessor) -> Result<()> {
        let refused = |message: &str| Err(Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST, message.to_owned()));
        let holds = self.cold_archive(&cold.table).is_some_and(|archive| archive.manifests.contains(&cold.summary));
        match head_step::cold_successor_verdict(holds, self.meta.restored_after(cold.root.frontier.0)) {
            head_step::ColdSuccessorVerdict::Admit => Ok(()),
            head_step::ColdSuccessorVerdict::MissingPredecessor =>
                refused("A cold manifest's successor names a manifest this head's archive does not hold"),
            head_step::ColdSuccessorVerdict::PredatesRestore =>
                refused("A cold manifest's successor predates a restore"),
        }
    }

    /// Whether this head's archive already holds the successor `cold` publishes in place of its predecessor.
    pub fn holds_cold_successor(&self, cold: &rtdb_catalog::ColdSuccessor) -> bool {
        self.cold_archive(&cold.table).is_some_and(|archive| {
            head_step::holds_cold_successor_state(
                archive.manifests.contains(&cold.successor_summary),
                archive.manifests.contains(&cold.summary),
            )
        })
    }

    /// Replaces `table`'s [`rtdb_catalog::ColdArchiveRoot`] on this head and its snapshot view.
    pub fn with_cold_archive(
        &self,
        table: TableRef,
        archive: rtdb_catalog::ColdArchiveRoot,
    ) -> Result<Self> {
        let meta = Arc::new(self.meta.with_cold_archive(table, archive)?);
        Ok(self.clone().with_meta(meta))
    }

    /// Atomically replaces one [`rtdb_catalog::ColdManifestSummary`] in `table`'s cold archive.
    pub fn replace_cold_manifest(
        &self,
        table: &TableRef,
        old_manifest_key: &rtdb_unit_contract::key::ObjectKey,
        new_summary: rtdb_catalog::ColdManifestSummary,
    ) -> Result<Self> {
        let meta = Arc::new(self.meta.replace_cold_manifest(table, old_manifest_key, new_summary)?);
        Ok(self.clone().with_meta(meta))
    }

    /// Durable MVCC manifest of native `RTDBTS04` instant-series blocks carried by this head.
    pub fn instant_series(&self) -> &crate::history::InstantSeriesManifest {
        self.meta.instant_series()
    }

    /// Replaces the durable instant-series manifest carried by this head.
    pub fn with_instant_series(&self, manifest: crate::history::InstantSeriesManifest) -> Self {
        let meta = Arc::new(self.meta.with_instant_series(manifest));
        self.clone().with_meta(meta)
    }

    /// Applies one durable [`crate::history::InstantSeriesDelta`] onto this head.
    pub fn apply_instant_series_delta(&self, delta: &crate::history::InstantSeriesDelta) -> Result<Self> {
        let meta = Arc::new(self.meta.apply_instant_series_delta(delta)?);
        Ok(self.clone().with_meta(meta))
    }

    pub fn applied_version(&self) -> Version { self.basis.head().version() }

    /// The applied Home position, including control records beyond the row cut.
    pub fn ordering_position(&self) -> u64 { self.applied_version().0 }

    pub fn incarnation(&self) -> u64 { self.meta.incarnation_at(self.ordering_position()) }

    pub fn with_applied_version(mut self, version: Version) -> Self {
        self.basis = self.basis.advanced(version);
        self
    }

    /// Carry a read basis across physical replacement. Advancing the row
    /// cut invalidates any timestamp belonging to the previous version.
    fn preserving(mut self, previous: AppliedBasis) -> Self {
        self.basis = previous.rebased(self.basis.row_cut());
        self
    }

    /// This head under `meta`, keeping its rows: only for metadata that changes neither the cold archives nor the erase
    /// history the rows read. The basis is carried onto `meta`'s row cut.
    fn replacing_meta(mut self, meta: Arc<DbHead>) -> Self {
        self.basis = self.basis.rebased(meta.head().basis.version());
        self.meta = HeadMeta(meta);
        self
    }

    /// Capture the journal's answer at its own position, rejecting an
    /// already newer applied position. The row cut lies at or below it, so a
    /// captured head holds no decision beyond `at`, which is what lets a
    /// successor resume directly after its fresh head.
    /// `recorded` is the time of the journal's recorded cut. Full evidence stays with the journal.
    pub fn captured_at(mut self, at: Version, recorded: Option<Option<Timestamp>>) -> Option<Self> {
        self.basis = self.basis.capture(at, recorded)?;
        Some(self)
    }

    pub fn basis_head(&self) -> BasisHead { self.basis.head() }

    /// The live index over the resident files of the catalog this head reads.
    pub fn snapshot(&self) -> &Snapshot { self.rows.snapshot() }

    /// The snapshot this head reads, without the catalog and metadata.
    pub fn into_snapshot(self) -> Snapshot { Arc::unwrap_or_clone(self.rows).into_snapshot() }

    /// The folded catalog whose resident leaves this head's snapshot reads.
    pub fn catalog(&self) -> &Arc<BoundedCatalog> { self.rows.catalog() }

    /// Whether this aligned head and its catalog hold the whole history.
    pub fn holds_full_history(&self) -> bool {
        !self.meta.placed()
    }

    /// This head reading `snapshot` instead, over the same catalog and metadata.
    pub fn with_snapshot(self, snapshot: Snapshot) -> Self {
        Self::new(snapshot, Arc::clone(self.catalog()), self.meta.0)
            .preserving(self.basis)
    }

    /// This head over `catalog`, compacting eligible metadata when its retained floor advances.
    pub fn with_catalog(self, catalog: Arc<BoundedCatalog>) -> Self {
        self.with_catalog_compacting(catalog, false)
    }

    fn with_catalog_compacting(self, catalog: Arc<BoundedCatalog>, compact_series: bool) -> Self {
        let floor = catalog.fold().read_floor();
        let raised = crate::history::floor_passes(self.catalog().fold().read_floor(), floor);
        let compact = match head_step::compaction_plan(raised, compact_series) {
            head_step::Compaction::Advance => true,
            head_step::Compaction::InspectSeries => self.meta.instant_series().needs_compact_below(floor),
            head_step::Compaction::Keep => false,
        };
        let meta = if compact {
            // The next root refuses a head that does not compact, so nothing is lost by keeping it whole until then.
            self.meta.compact_below(floor).map_or_else(|_| Arc::clone(&self.meta), Arc::new)
        } else {
            Arc::clone(&self.meta)
        };
        Self::new(self.snapshot().clone(), catalog, meta)
            .preserving(self.basis)
    }

    /// This head under `meta` instead, reading the same snapshot over the same catalog.
    pub fn with_meta(self, meta: Arc<DbHead>) -> Self {
        Self::new(self.snapshot().clone(), Arc::clone(self.catalog()), meta)
            .preserving(self.basis)
    }

    /// The head once the records of `writes` are folded, which leave `meta`. Their erases act on it afterwards ([`Self::step`]).
    pub fn recorded(&self, writes: &[&crate::live::StagedWrite], meta: Arc<DbHead>) -> Result<Self> {
        let Self { rows, meta: _, basis } = self;
        let IndexRows { snapshot, catalog } = &**rows;
        Ok(Self::new(snapshot.with_applied_group(writes)?, Arc::clone(catalog), meta).with_applied_version(basis.head().version()))
    }

    /// The head of a database no flush has published yet: a catalog named under `database id` and an empty live index.
    /// Its registry holds the batch-time table alone, which a flush publishes though no transaction writes it.
    #[allow(clippy::expect_used, reason = "The one entry is the batch-time table, whose name is a supported constant.")]
    pub fn empty(
        database_id: SpaceId, meta: DbHead, store: &Arc<UnitStore>, cache: Arc<PageCache>, config: TrieConfig, lineage_keys: LineageKeys,
    ) -> Self {
        let registry = TableCatalog::default().with_entries_for([rtdb_fold_core::temporal::time_map::batches_table()])
            .expect("the batch-time table is a supported name");
        let catalog = BoundedCatalog::empty(database_id, registry, store.clone(), lineage_keys.object_names().clone(), cache);
        let snapshot = Snapshot::new(Arc::default(), Arc::clone(catalog.table_catalog()), Arc::new(LiveIndex::new(None, config)), lineage_keys);
        Self::new(snapshot, Arc::new(catalog), Arc::new(meta))
    }

    /// The head over `catalog` and `live`, whose file view holds every table whose leaves are resident now: those
    /// changed since install and those in the page cache.
    pub fn from_parts(catalog: BoundedCatalog, meta: Arc<DbHead>, live: LiveIndex, lineage_keys: LineageKeys) -> Result<Self> {
        let view = resident_view(&catalog, &meta)?;
        let snapshot = Snapshot::new(Arc::new(view), Arc::clone(catalog.table_catalog()), Arc::new(live), lineage_keys);
        Ok(Self::new(snapshot, Arc::new(catalog), meta))
    }

    /// The head of a published image: the catalog installed from `root`, the head its register snapshots record, and `live`.
    pub async fn install(root: ObjectRef, store: &Arc<UnitStore>, cache: Arc<PageCache>, live: LiveIndex, lineage_keys: LineageKeys) -> Result<Self> {
        Self::install_with(root, store, cache, live, lineage_keys, &crate::BaseHead, None, |catalog| {
            catalog.head_image_with(&crate::BaseHead, &crate::catalog_image::inventory::base_inventory())
        }).await?.with_limits(HeadLimits::default())
    }

    /// `memory` pays for the image as long as a head derived from this one lives.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn install_with(
        root: ObjectRef, store: &Arc<UnitStore>, cache: Arc<PageCache>, live: LiveIndex, lineage_keys: LineageKeys,
        codec: &'static dyn crate::HeadExtension, memory: Option<Arc<crate::catalog_image::HeadMemory>>,
        open_head: impl FnOnce(&BoundedCatalog) -> Result<Option<DbHead>>,
    ) -> Result<Self> {
        let (store, names) = (store.clone(), lineage_keys.object_names().clone());
        let catalog = match memory {
            Some(memory) => BoundedCatalog::install_charged(root, store, names, cache, codec, memory).await?,
            None => BoundedCatalog::install(root, store, names, cache, codec).await?,
        };
        let meta = open_head(&catalog)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::HEAD_INSTALL, "The catalog root records no head"))?;
        let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::clone(catalog.table_catalog()), Arc::new(live), lineage_keys);
        Ok(Self::new(snapshot, Arc::new(catalog), Arc::new(meta)))
    }

    /// This head with its live index sealed, so the rows applied so far can be frozen for a flush cut while later
    /// applies go to a new segment.
    pub fn seal_live(&self) -> Self { self.over_live(self.live().seal()) }

    /// This head with every live segment merged into one sealed segment ([`LiveIndex::seal_merged`]): what a boundary
    /// cut freezes.
    pub fn seal_live_merged(&self) -> Result<Self> { Ok(self.over_live(self.live().seal_merged()?)) }

    /// This head over `live`, preserving snapshot floor, label columns, drops, and masks.
    pub fn with_live(&self, live: LiveIndex) -> Self {
        let snapshot = self.snapshot().clone().with_durable_live(Arc::new(live));
        self.clone().with_snapshot(snapshot)
    }

    /// This head over `live`, which holds the same rows.
    fn over_live(&self, live: LiveIndex) -> Self {
        let held = self.snapshot();
        let snapshot = Snapshot::new(
            Arc::clone(held.trie_catalog_ref()), Arc::clone(held.shared_table_catalog()), Arc::new(live), held.lineage_keys().clone(),
        ).with_masks(held.masks());
        self.clone().with_snapshot(snapshot)
    }

    /// This head with `placements`, the placement classes a global record of home's stream declared, in its table
    /// catalog ([`Snapshot::with_declared_placements`]); its cut is unchanged (SHARD-v1 V6, §7).
    pub fn with_declared_placements(
        &self, placements: &std::collections::BTreeMap<rtdb_storage_encoding::id::TableRef, rtdb_storage_encoding::id::PlacementClass>,
    ) -> rtdb_value::error::Result<Self> {
        Ok(self.clone().with_snapshot(self.snapshot().with_declared_placements(placements)?))
    }

    /// This head reading under `erased`, the erases of its lineage chain as of the caller's latest ledger read.
    pub fn with_lineage_erasures(&self, erased: Arc<rtdb_fold_core::erasure::LineageErasures>) -> Self {
        self.clone().with_snapshot(self.snapshot().clone().with_lineage_erasures(erased))
    }

    /// This head for the decision of the write that keeps its answers in `own` ([`Snapshot::asking`]).
    pub fn asking(&self, own: &Arc<rtdb_erase_ledger::looked_up::OwnAnswers>) -> Self {
        self.clone().with_snapshot(self.snapshot().clone().asking(own))
    }

    /// This head under masks that hold every erased row of `tables` ([`Snapshot::whole_masks`]), and what holds the memory of the
    /// rows that were read for it. It is the head itself where its masks left out none of them.
    pub async fn whole(
        &self, tables: &std::collections::BTreeSet<TableRef>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(std::borrow::Cow<'_, Self>, Option<crate::snapshot::LeftRows>)> {
        let (masks, left) = self.snapshot().whole_masks(Some(tables), memory).await?;
        if left.is_none() { return Ok((std::borrow::Cow::Borrowed(self), None)); }
        Ok((std::borrow::Cow::Owned(self.with_lineage_erasures(masks)), left))
    }

    /// This head as [`Snapshot::without_masks`] reads it.
    pub fn without_masks(&self) -> Self {
        self.clone().with_snapshot(self.snapshot().clone().without_masks())
    }


    /// Admits the owner under the whole committed family mask and its own folded erases (SHARD-v2 R52).
    pub fn admit_lineage_erasures(&self, committed: &Arc<rtdb_fold_core::erasure::LineageErasures>) -> Self {
        let own = self.snapshot().lineage_erasures();
        if Arc::ptr_eq(own, committed) {
            return self.clone();
        }
        let mut masks = (**committed).clone();
        masks.extend(own);
        self.with_lineage_erasures(Arc::new(masks))
    }

    /// This head, whose reads ask `reader` once for what a missing key's explanation may have missed past `ledgers`.
    pub fn with_erasure_reader(
        mut self,
        reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
        ledgers: Arc<rtdb_fold_core::erasure::LedgerMark>,
    ) -> Self {
        // The freshly masked head owns its index rows. Attaching the reader
        // changes neither the catalog nor the history projecting those masks.
        Arc::make_mut(&mut self.rows).snapshot.set_erasure_reader(reader, ledgers);
        self
    }

    /// This head reading its files through `successors` for the reading database.
    pub fn following(&self, successors: Arc<dyn rtdb_catalog::Successors>) -> Self {
        let prior = self.catalog().successors();
        if head_step::reuse_successors(Arc::ptr_eq(prior, &successors), prior.none_apply(), successors.none_apply()) {
            return self.clone();
        }
        let snapshot = self.snapshot().clone().with_trie_catalog(Arc::new(TrieCatalog::default()));
        self.clone().with_snapshot(snapshot).with_catalog(Arc::new(self.catalog().with_successors(successors)))
    }

    /// This head following the successors `previous` follows, where its own catalog, rebuilt from an image, follows
    /// none: a head that replaces a reader's keeps that reader's view of what an erase replaced.
    pub fn keeping_successors_of(self, previous: &HeadState) -> Self {
        if !self.catalog().successors().none_apply() { return self; }
        self.following(Arc::clone(previous.catalog().successors()))
    }

    /// This head refusing every retry key `previous` refuses as expired: a head that replaces another never forgets the
    /// keeper bound compaction may already have dropped receipts under (`spec/transaction.allium`).
    pub fn keeping_witness_of(self, previous: &HeadState) -> Self {
        match self.meta.keeping_witness_of(&previous.meta) {
            Some(meta) => self.with_meta(Arc::new(meta)),
            None => self,
        }
    }

    /// Install a verified checkpoint. Only sketch adoption changed the
    /// prepared image's table statistics. Preserve the staged identities.
    pub fn with_checkpoint_image(
        &self, image: &BoundedCatalog, through: Timestamp, window: std::time::Duration, pin: Option<Timestamp>,
    ) -> Self {
        let next = if Arc::ptr_eq(self.catalog().table_catalog(), image.table_catalog()) {
            self.clone()
        } else {
            self.with_statistics_of(image.clone())
        };
        next.with_catalog_compacting(Arc::new(image.with_published(through, window, pin)), true)
    }

    pub async fn localize_fork_pages(&self) -> Result<Self> {
        Ok(self.clone().with_catalog(Arc::new(self.catalog().localize_fork_pages().await?)))
    }

    /// This head with the sketches of each table whose page it cannot encode cleared: what a root cut with no record
    /// appended holds, since no `SketchesDropped` can precede it.
    pub fn without_pending_sketches(&self) -> Result<Self> {
        if !self.catalog().sketches_pending() { return Ok(self.clone()); }
        Ok(self.with_statistics_of(self.catalog().without_pending_sketches()?))
    }

    /// This head over `catalog`, which differs from its own only in the statistics planning reads.
    fn with_statistics_of(&self, catalog: BoundedCatalog) -> Self {
        let tables = self.snapshot().table_catalog().with_statistics_of(catalog.table_catalog());
        let snapshot = self.snapshot().clone().with_table_catalog(Arc::new(tables));
        Self::new(snapshot, Arc::new(catalog), Arc::clone(&self.meta))
            .preserving(self.basis)
    }

    /// This head with `limits` on its fold metadata's maps: they are not part of the image, so an installed head starts
    /// with the defaults.
    pub fn with_limits(&self, limits: HeadLimits) -> Result<Self> {
        Ok(self.clone().with_meta(Arc::new(self.meta.as_ref().clone().with_limits(limits)?)))
    }

    pub fn cut(&self) -> Cut { self.meta.head() }

    pub fn check_not_undone(&self, position: u64) -> Result<()> { self.meta.check_not_undone(position) }

    pub fn live(&self) -> &LiveIndex { self.snapshot().live() }

    /// Negative evidence for a row write on this installed history only.
    /// A flush can overshoot the last write. Private and staged rows need
    /// inspection even when both durable frontiers are quiet.
    pub fn may_have_written_since(&self, table: &TableRef, after: Version) -> bool {
        let live_newer = self.live().last_writes().get(table).is_some_and(|at| at.tx_id.0 > i64::try_from(after.0).unwrap_or(i64::MAX));
        let catalog_newer = self.catalog().flushed(table).is_some_and(|through| through > after);
        let has_overlay = self.snapshot().overlay_segments(table).next().is_some();
        head_step::may_have_written_since_any(live_newer, catalog_newer, has_overlay)
    }

    /// Loads the leaves of `tables` through the page cache and puts their files in the snapshot's view.
    /// The view keeps the other tables only while their leaves stay resident, so it never outgrows the cache.
    /// Those of `tables` whose files the catalog holds and this head's view does not read yet.
    pub fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef> {
        tables.into_iter()
            .filter(|table| self.catalog().flushed(table).is_some() && !self.snapshot().trie_catalog().holds(table))
            .cloned().collect()
    }

    pub async fn make_resident(&self, tables: &[TableRef]) -> Result<HeadState> {
        let mut loaded = Vec::with_capacity(tables.len());
        for table in tables {
            loaded.push(self.catalog().tries(table).await?);
        }
        let requested: BTreeSet<&TableRef> = tables.iter().collect();
        let mut view = self.snapshot().trie_catalog().retaining(|table| {
            requested.contains(&table) || self.catalog().is_resident(table)
        });
        for tries in &loaded {
            view = view.with_live_tries(tries.table().clone(), scan_tries(tries, &self.meta)?)?;
        }
        let snapshot = self.snapshot().clone().with_trie_catalog(Arc::new(view));
        Ok(self.clone().with_snapshot(snapshot))
    }

    /// Whether this head reads the stored file or page view `file` for `table`.
    pub async fn reads_file(&self, table: &TableRef, file: &str) -> Result<bool> {
        let head = self.make_resident(std::slice::from_ref(table)).await?;
        Ok(head.snapshot().trie_catalog().iter_tries(table).any(|trie| trie.reads(file)))
    }

    /// This head with what [`HeadState::step`] reads to fold `event` resident: the leaves of its
    /// [`HeadState::touched_tables`], and the column sketches of an erase-absorbing publication's outputs.
    pub async fn make_event_resident(&self, event: &CatalogEvent) -> Result<HeadState> {
        let tables = self.touched_tables(event);
        let catalog = self.catalog().prepare_tables(&tables).await?;
        let resident = self.clone().with_catalog(Arc::new(catalog)).make_resident(&tables).await?;
        let catalog = resident.catalog().with_absorbed_sketches(event, &PublishedSketches).await?;
        Ok(resident.with_catalog(Arc::new(catalog)))
    }

    /// This head restored in place by `restore`: the fold rolled back, every file admitted before its record read
    /// under its cap, and the catalog advanced to the record, so a job planned on the next root is not taken for one
    /// planned before the restore. The head's live index must be empty, every row flushed into the files the cap reaches.
    pub fn restored(&self, restore: Restore) -> Result<Self> {
        if !head_step::restore_live_empty(self.live().row_count()) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_UNFLUSHED, "A restore folds only over a head with every row flushed"));
        }
        let catalog = Arc::new(self.catalog().resident_step(Version(restore.at), &CatalogEvent::Advance)?
            .map_err(|CatalogRefusal(decision)| Anomaly::from_code(crate::errors::RESTORE_CATALOG,
                format!("The catalog refused to advance to a restore: {decision:?}")))?);
        let meta = Arc::new(self.meta.restored(restore)?);
        let view = resident_view(self.catalog(), &meta)?;
        let snapshot = self.snapshot().clone().with_trie_catalog(Arc::new(view));
        Ok(Self::new(snapshot, catalog, meta))
    }

    pub fn with_census(self, census: crate::census::CensusFold) -> Self {
        let meta = Arc::new(self.meta.as_ref().clone().with_census_fold(census));
        self.replacing_meta(meta)
    }

    /// The totals of `counted`, a census of this head's rows, by the name of each table that has a live row.
    /// Refuses a census that counts a table this head has no name for, since its rows would be left out of the answer.
    pub fn named_totals(&self, counted: &crate::census::Aggregate) -> Result<crate::census::TableTotals> {
        let keys = self.snapshot().lineage_keys();
        let named: crate::census::TableTotals = self.catalog().tables().chain(self.snapshot().table_names())
            .map(|table| (table, counted.table(crate::census::table_id(keys, table))))
            .filter(|(_, totals)| *totals != crate::census::Totals::default())
            .map(|(table, totals)| (table.clone(), totals)).collect();
        if !head_step::names_every_table(named.len(), counted.table_count()) { return Err(crate::census::totals_mismatch()); }
        Ok(named)
    }

    pub async fn read_census_snapshot(&self, digest: rtdb_storage_encoding::hash::Digest) -> Result<crate::census::CensusFold> {
        let database = uuid::Uuid::from_bytes(self.cut().basis.database_id());
        self.catalog().read_census_snapshot(database, digest).await
    }

    pub async fn load_restore_census(
        &self, restore: &Restore, snapshot: &crate::sections::CensusSnapshot,
    ) -> Result<crate::census::CensusFold> {
        let census = self.read_census_snapshot(snapshot.base_digest()?).await?;
        if census.time() != restore.cap || restore.marker_commit != Some(census.moment_time())
        {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted restore census disagrees with the restored cut"));
        }
        Ok(census)
    }

    /// The persisted census a capped fork's genesis names. Replay loads it, since a later rebuild could find rows purged.
    pub async fn load_birth_census(&self, snapshot: &crate::sections::CensusSnapshot) -> Result<crate::census::CensusFold> {
        let owed = self.meta.census_fold();
        let census = self.read_census_snapshot(snapshot.base_digest()?).await?;
        let deferred = owed.deferred_boundary();
        if !head_step::birth_census_matches(
            deferred.is_some(),
            deferred.is_some_and(|cut| census.time() == cut.system_time),
            census.moment_time() == owed.moment_time(),
        ) {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted birth census disagrees with the inherited cut"));
        }
        Ok(census)
    }

    /// The first version from which this head names every erase after it: no ledger entry of a later erase is retired, and
    /// the masks left the rows of none in the ledger for a table that `asked` takes. An erase that this history has not
    /// reflected yet counts at the head. None if every row is named.
    pub fn erases_named_from(&self, asked: impl Fn(&TableRef) -> bool) -> Option<Version> {
        let masks = self.snapshot().lineage_erasures();
        let retired = masks.retired().filter_map(|(issuer, through)| self.meta.last_erase_through(issuer, through));
        let left = masks.left_rows().filter(|(table, _)| asked(table))
            .map(|(_, left)| self.meta.erase_on_history(left.issuer, left.position).unwrap_or(self.meta.head().basis.version()));
        retired.chain(left).max()
    }

    /// The tables of which the masks left rows in the ledger that an erase took at `from` or later ([`DbHead::left_erase_since`]).
    pub fn tables_left_since(&self, from: Version) -> BTreeSet<TableRef> {
        self.snapshot().lineage_erasures().left_rows().filter(|(_, left)| self.meta.left_erase_since(*left, from))
            .map(|(table, _)| table.clone()).collect()
    }

    pub fn reflected_erase_prefix(&self, database: [u8; 16]) -> Option<u64> {
        self.meta.applied_erase_mask(database).max(self.meta.shared_ancestor_through(database))
    }

    pub async fn open_lineage_masks(
        &self, reader: &rtdb_erase_ledger::erase_ledger::ErasureReader,
        erases: &[([u8; 16], u64)],
    ) -> Result<rtdb_fold_core::erasure::LineageErasures> {
        let ranges = erases.iter().map(|&(issuer, through)| {
            (issuer, self.reflected_erase_prefix(issuer), through)
        }).collect::<Vec<_>>();
        reader.open_inherited_masks(&ranges).await
    }

    pub fn census_for_lineage_masks(
        &self, at: Timestamp, masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<crate::census::CensusFold> {
        let mut census = self.meta.census_fold().clone();
        let catalog = self.snapshot().table_catalog();
        let masks = self.meta.source_erasures(masks);
        census.apply_masks(at, self.snapshot().lineage_keys(), catalog.entries().map(|entry| &entry.table), &masks)?;
        Ok(census)
    }

    pub async fn load_lineage_mask_census(
        &self, snapshot: &crate::sections::CensusSnapshot, masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<crate::census::CensusFold> {
        let digest = snapshot.base_digest()?;
        let census = self.read_census_snapshot(digest).await?;
        let before = self.meta.census_fold();
        if !head_step::lineage_mask_census_matches(
            census.time() == before.time(),
            census.moment_time().0,
            before.moment_time().0,
        ) {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The lineage mask census disagrees with the cut"));
        }
        let derived = self.census_for_lineage_masks(census.moment_time(), masks)?;
        BoundedCatalog::check_census_digest(&derived, digest)?;
        Ok(derived)
    }

    /// Each table that one commit dropped and defined again, by its census id, with the position of that commit.
    fn redefined_generations(&self) -> impl Iterator<Item = (rtdb_storage_encoding::id::Iid, u64)> + '_ {
        let keys = self.snapshot().lineage_keys();
        self.meta.definitions().redefined_as_dropped()
            .map(move |(table, generation)| (crate::census::table_id(keys, table), generation))
    }

    /// This head with a census that counts no row of an earlier table of a name, which one from an earlier build may.
    /// A census that a fork still owes is left as it is: the persisted one replaces it.
    pub fn counting_present_tables(self) -> Result<Self> {
        if self.meta.census_fold().deferred_boundary().is_some() { return Ok(self); }
        let mut census = self.meta.census_fold().clone();
        if !census.end_earlier_tables(self.redefined_generations())? { return Ok(self); }
        Ok(self.with_census(census))
    }

    pub fn with_folded_lineage_mask(
        self, at: Version, erases: &[([u8; 16], u64)], census: crate::census::CensusFold,
    ) -> Self {
        let meta = self.meta.record_lineage_masks(at, erases).with_census_fold(census);
        self.with_meta(Arc::new(meta))
    }

    /// The tables whose leaves `step` needs resident to fold `event`.
    pub fn touched_tables(&self, event: &CatalogEvent) -> Vec<TableRef> {
        match event {
            CatalogEvent::Publish(record) =>
                self.snapshot().table_catalog().table_of(record.publication().table_oid).cloned().into_iter().collect(),
            CatalogEvent::Removed { table_oid, .. } =>
                self.snapshot().table_catalog().table_of(*table_oid).cloned().into_iter().collect(),
            CatalogEvent::Erase(_) | CatalogEvent::Advance | CatalogEvent::DropSketches(_) => Vec::new(),
        }
    }

    /// Applies an ordered catalog event with its authenticated leaves loaded on demand.
    #[cfg(test)]
    pub async fn apply_catalog_event(&self, at: Version, event: &CatalogEvent) -> Result<CatalogApplyOutcome> {
        match self.with_staged_allocations()?.step_loaded(at, event, &PublishedSketches).await? {
            Ok(catalog) => self.with_catalog_event(catalog, event).map(CatalogApplyOutcome::Applied),
            Err(refusal) => Ok(CatalogApplyOutcome::Unchanged(refusal)),
        }
    }

    /// Folds one catalog event at `at`, which [`HeadState::make_event_resident`] must have made resident.
    ///
    /// A publication with a tail moves the rows of `(lo, hi]` into files. The live index absorbs them only once every
    /// table holding live rows at or below `hi` has published that tail: a flush cut appends one `Publish` per table,
    /// and absorbing on the first would hide the other tables' rows until theirs is folded.
    /// The live index is keyed by version and a tail is a version range, so `hi` is the transaction the cut ends at.
    pub fn step(&self, at: Version, event: &CatalogEvent) -> Result<HeadState> {
        let catalog = self.with_staged_allocations()?.resident_step(at, event)?
            .map_err(|refusal| Anomaly::from_code(crate::errors::HEAD_STEP, format!("The catalog refused an event: {:?}", refusal.0)))?;
        self.with_catalog_event(catalog, event)
    }

    /// [`Self::step`] for an event that is not in the log yet: it refuses a publication after which its table could not be read.
    /// The step alone leaves the table out of the view of a reader that follows successors, so the next read would be the first
    /// to refuse, and by then the record is durable. The view is built here as [`Self::make_resident`] builds it, from the files as
    /// published. What their successors say depends on the keyrings and not on the record, and is not read.
    pub fn step_opening(&self, at: Version, event: &CatalogEvent) -> Result<HeadState> {
        let next = self.step(at, event)?;
        let CatalogEvent::Publish(record) = event else { return Ok(next) };
        let table = next.catalog().published_table(record).map_err(|refusal|
            Anomaly::from_code(crate::errors::HEAD_STEP, format!("The catalog folded a publication it cannot resolve: {:?}", refusal.0)))?;
        let tries = next.catalog().tries_as_published(table).ok_or_else(||
            Anomaly::from_code(crate::errors::HEAD_STEP, "The files of a published table are not resident, so nothing says that it opens"))?;
        next.snapshot().trie_catalog().with_live_tries(table.clone(), scan_tries(&tries, &next.meta)?)?;
        Ok(next)
    }

    /// The catalog with the oids this head's staged transactions allocated, which the database's one allocator gave in
    /// transaction order: what a flush names its tables' oids from.
    pub fn with_staged_allocations(&self) -> Result<BoundedCatalog> {
        self.catalog().with_allocations_of(self.snapshot().table_catalog())
    }

    /// This head's catalog with what only its live index knows of the table registry: the oids, the column types and the
    /// declarations of its unflushed writes. A flush folds them with the rows it moves ([`HeadState::step`]). A root
    /// rebuilt from the whole state moves no row through a step, so its registry starts here.
    pub fn with_live_registry(&self) -> Result<BoundedCatalog> {
        let catalog = self.with_staged_allocations()?;
        let mut registry = catalog.table_catalog().as_ref().clone();
        for table in self.live().table_names() {
            let segments: Vec<_> = self.live().table_segments(table).collect();
            for live in segments.into_iter().rev() {
                if live.row_count() == 0 {
                    registry = registry.with_declarations([(table, live.declared_columns())])?;
                    continue;
                }
                let types = rtdb_catalog::TableMeta {
                    column_types: live.column_types().clone(), declared_columns: live.declared_columns().clone(), ..Default::default()
                };
                registry = registry.fold(&std::collections::BTreeMap::from([(table.clone(), types)]))?;
            }
        }
        with_registry(catalog, registry)
    }

    fn fold_tail_metadata(
        tail: &[Arc<crate::live::LiveTable>],
        seed: rtdb_storage_encoding::id::StatsSeed,
    ) -> Result<(rtdb_catalog::TableMeta, bool)> {
        let mut delta = rtdb_catalog::TableMeta::default();
        let mut erased = false;
        for live in tail {
            let (metadata, _reservation) = live.block_metadata(seed)?;
            delta = delta.fold(&metadata)?;
            erased |= live.holds_erase()?;
        }
        Ok((delta, erased))
    }

    /// `catalog` with the statistics of the rows a flush's `Publish` of `table` moved out of the live index folded into
    /// its stats page: the row count, the column types and the column sketches under the lineage's stats seed.
    /// Writer and follower fold the same frozen rows, so their stats pages agree.
    fn with_tail_statistics(&self, catalog: BoundedCatalog, table: &TableRef, lo: Version, hi: Version) -> Result<BoundedCatalog> {
        let tx = i64::try_from(hi.0).map(TxId)
            .map_err(|_| Anomaly::from_code(crate::errors::HEAD_STEP, "A publication tail exceeds the transaction id range"))?;
        let tail = self.live().tail_tables(table, tx);
        if tail.is_empty() { return Ok(catalog); }
        let (mut delta, erased) = Self::fold_tail_metadata(&tail, self.snapshot().lineage_keys().stats_seed())?;
        let dropped = catalog.table_catalog().metadata(table).and_then(|meta| meta.sketches_dropped);
        let sketches = tail_sketches(lo, catalog.last_erase(table), dropped.map(|drop| drop.at), erased);
        if !matches!(sketches, TailSketches::Join) { delta.hlls.clear(); }
        // A Classic erase folds no catalog `Erase`, so its tail is where the table's sketches are dropped.
        let registry = if matches!(sketches, TailSketches::Drop) {
            catalog.table_catalog().without_sketches(table)
        } else {
            catalog.table_catalog().as_ref().clone()
        };
        let sketched = !delta.hlls.is_empty();
        let schema = registry.fold(&std::collections::BTreeMap::from([(table.clone(), delta)]))?;
        let schema = if sketched { schema.with_sketches_changed(table) } else { schema };
        catalog.with_table_catalog(Arc::new(schema))
    }

    fn published_table_for(catalog: &BoundedCatalog, event: &CatalogEvent) -> Result<Option<TableRef>> {
        let CatalogEvent::Publish(record) = event else { return Ok(None); };
        let table = catalog.published_table(record).map_err(|refusal| {
            Anomaly::from_code(crate::errors::HEAD_STEP, format!("The catalog folded a publication it cannot resolve: {:?}", refusal.0))
        })?;
        Ok(Some(table.clone()))
    }

    fn catalog_event_view(
        &self, catalog: &BoundedCatalog, event: &CatalogEvent, published: Option<&TableRef>,
    ) -> Result<Arc<TrieCatalog>> {
        let before = self.snapshot().trie_catalog_ref();
        let (CatalogEvent::Publish(_), Some(table)) = (event, published) else { return Ok(Arc::clone(before)); };
        match catalog.resident_tries(table) {
            Some(tries) => Ok(Arc::new(before.with_live_tries(table.clone(), scan_tries(&tries, &self.meta)?)?)),
            // A reader that follows successors drops the table from the view; its next read loads it through
            // `make_resident`, which follows them.
            None => Ok(Arc::new(before.retaining(|resident| resident != table))),
        }
    }

    fn catalog_event_absorbed(
        &self, catalog: &BoundedCatalog, event: &CatalogEvent, published: Option<&TableRef>,
    ) -> Result<Option<LiveIndex>> {
        let CatalogEvent::Publish(record) = event else { return Ok(None); };
        let Some((_, hi)) = record.publication().tail else { return Ok(None); };
        absorbed(self.cut().basis.database, self.live(), catalog, published, hi)
    }

    fn catalog_event_stats(
        &self, catalog: BoundedCatalog, event: &CatalogEvent, published: Option<&TableRef>,
    ) -> Result<BoundedCatalog> {
        match event {
            CatalogEvent::Publish(record) => match (record.publication().tail, published) {
                (Some((lo, hi)), Some(table)) => self.with_tail_statistics(catalog, table, lo, hi),
                _ => Ok(catalog),
            },
            // Whether or not this replica can read the table's sketches, so that every replica names the same pages.
            CatalogEvent::Erase(taint) if catalog.table_catalog().metadata(taint.table()).is_some() =>
                catalog.with_table_catalog(Arc::new(catalog.table_catalog().without_sketches(taint.table()))),
            CatalogEvent::DropSketches(tables) => {
                let mut registry = catalog.table_catalog().as_ref().clone();
                for dropped in tables {
                    let table = registry.table_of(dropped.oid).cloned().ok_or_else(|| Anomaly::from_code(crate::errors::HEAD_STEP,
                        format!("A sketch drop names the unregistered table oid {}", dropped.oid)))?;
                    registry = registry.with_sketches_dropped(&table, catalog.at(), Timestamp(dropped.through));
                }
                with_registry(catalog, registry)
            }
            _ => Ok(catalog),
        }
    }

    fn catalog_event_sketches_and_declarations(
        &self, catalog: BoundedCatalog, event: &CatalogEvent, published: Option<&TableRef>, absorbed: Option<&LiveIndex>,
    ) -> Result<BoundedCatalog> {
        let catalog = match (event, published) {
            (CatalogEvent::Publish(record), Some(table)) if record.absorbs_erase_rewrite() => {
                let absorbed_sketches = catalog.absorbed_sketches(record).ok_or_else(|| Anomaly::from_code(crate::errors::HEAD_STEP,
                    "An erase-absorbing publication was folded before its outputs' column sketches were read"))?;
                let registry = catalog.table_catalog().with_sketches_joined(table, absorbed_sketches.sketches())?;
                with_registry(catalog, registry)?
            }
            _ => catalog,
        }.without_absorbed_sketches();
        let Some(flushed) = absorbed.and_then(LiveIndex::flushed) else { return Ok(catalog); };
        let mut declarations = self.live().schema_only_through(flushed.tx_id).peekable();
        if declarations.peek().is_none() { return Ok(catalog); }
        let registry = catalog.table_catalog().with_declarations(declarations)?;
        catalog.with_table_catalog(Arc::new(registry))
    }

    fn catalog_event_live(
        &self, event: &CatalogEvent, published: Option<&TableRef>, absorbed: Option<LiveIndex>,
    ) -> Arc<LiveIndex> {
        let mut live = match absorbed {
            Some(live) => Arc::new(live),
            None => Arc::clone(self.snapshot().live_ref()),
        };
        if let (CatalogEvent::Publish(record), Some(table)) = (event, published)
            && head_step::publish_clears_batch_history(
                record.publication().tail.is_some(),
                *table == rtdb_fold_core::temporal::time_map::batches_table(),
            )
        {
            live = Arc::new((*live).clone().without_batch_history());
        }
        live
    }

    fn catalog_event_meta(&self, event: &CatalogEvent) -> Result<Arc<DbHead>> {
        let CatalogEvent::Publish(record) = event else { return Ok(Arc::clone(&self.meta)); };
        let replacement = record.cold_replacement();
        let successor = record.cold_successor();
        match (head_step::cold_meta_update(replacement.is_some(), successor.is_some()), replacement, successor) {
            (head_step::ColdMetaUpdate::Replacement, Some(cold), _) => {
                self.check_cold_archive(cold)?;
                let mut archive = match self.cold_archive(&cold.table) {
                    Some(existing) => existing.clone(),
                    None => rtdb_catalog::ColdArchiveRoot::default(),
                };
                archive.push_summary(cold.summary.clone())?;
                Ok(Arc::new(self.meta.with_cold_archive(cold.table.clone(), archive)?))
            }
            (head_step::ColdMetaUpdate::Successor, _, Some(cold)) => {
                self.check_cold_successor(cold)?;
                Ok(Arc::new(self.meta.replace_cold_manifest(&cold.table, &cold.summary.manifest_key, cold.successor_summary.clone())?))
            }
            _ => Ok(Arc::clone(&self.meta)),
        }
    }

    fn with_catalog_event(&self, catalog: BoundedCatalog, event: &CatalogEvent) -> Result<Self> {
        let published = Self::published_table_for(&catalog, event)?;
        let view = self.catalog_event_view(&catalog, event, published.as_ref())?;
        let absorbed = self.catalog_event_absorbed(&catalog, event, published.as_ref())?;
        let catalog = self.catalog_event_stats(catalog, event, published.as_ref())?;
        let catalog = self.catalog_event_sketches_and_declarations(catalog, event, published.as_ref(), absorbed.as_ref())?;
        let live = self.catalog_event_live(event, published.as_ref(), absorbed);
        let snapshot = Snapshot::new(view, Arc::clone(catalog.table_catalog()), live, self.snapshot().lineage_keys().clone())
            .with_masks(self.snapshot().masks());
        let meta = self.catalog_event_meta(event)?;
        let next = Self::new(snapshot, Arc::new(catalog), meta);
        debug_assert_eq!(next.meta.census_aggregate(), self.meta.census_aggregate());
        Ok(next)
    }
}

#[async_trait::async_trait]
impl crate::snapshot::ReadBasis for HeadState {
    fn snapshot(&self) -> &Snapshot { HeadState::snapshot(self) }
    fn cut(&self) -> Cut { HeadState::cut(self) }
    fn shown_from(&self, table: &TableRef, cut: Cut) -> u64 { self.meta.shown_from(table, cut.basis.version()) }
    fn check_not_undone(&self, position: u64) -> Result<()> { self.meta.check_not_undone(position) }
    fn undone_cap(&self, position: u64) -> Option<u64> { self.meta.undone_cap(position) }
    fn restored_by(&self, position: u64) -> u64 { self.meta.incarnation_at(position) }

    fn all_resident(&self) -> bool {
        self.catalog().tables().next().is_none()
    }

    fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef> {
        HeadState::unresident(self, tables)
    }

    async fn make_resident(&self, tables: &[TableRef]) -> Result<Self> {
        HeadState::make_resident(self, tables).await
    }
}

impl HeadState {
    /// The generation of `table` at `cut`, which its index sections are keyed under.
    pub fn generation_at(&self, table: &TableRef, cut: Cut) -> u64 {
        self.meta.definition_at_version(table, cut.basis.version()).map_or(0, |definition| definition.generation)
    }

    /// Checks the erase premise of the particular observation at `at` under this admitted head. An erase after `at` of a table
    /// that the answer read refuses it where this head does not name the rows of that erase: nobody can say here that it took
    /// none of the versions, and the reader reads again.
    pub fn check_answer_erasure(&self, erasure: &rtdb_read::query_witness::AnswerErasure, at: Version) -> Result<()> {
        let masks = self.snapshot().lineage_erasures();
        let unnamed = self.erases_named_from(|table| erasure.reads(table)).is_some_and(|named| named > at);
        erasure.check(
            |unit| masks.closes_in_memory(&unit.0),
            |table, version| unnamed || crate::erasure::hidden(masks, table, version),
        )
    }

    /// What the files of this head still lack through `cut`: the group a flush owes, what may leave the live index and
    /// whether a root may claim the cut ([`crate::live::coverage`]).
    pub fn coverage(&self, cut: Version) -> Result<Coverage> { coverage(self.cut().basis.database, self.live(), self.catalog(), cut) }

    pub fn has_erase_above(&self, position: u64) -> bool {
        head_step::has_own_erase_above(self.meta.erasure().last_erase(), position)
    }

    /// Whether an erase took effect on this history above `position`: an own one, or an issuer's that a lineage mask applied.
    pub fn reflects_erase_above(&self, position: u64) -> bool {
        head_step::reflects_any_erase_above(
            self.meta.erasure().last_erase(),
            position,
            self.meta.erasure().reflects_lineage_erase_above(position),
        )
    }

    /// Only an extension on the same restore line can supply a held reader's missing erase admissions.
    pub fn erases_since(
        &self, held: rtdb_storage_encoding::coord::Cut, restore: Option<Version>,
    ) -> Result<Vec<(u64, Timestamp)>> {
        self.meta.require_applied(held)?;
        if self.meta.last_restore_marker() != restore {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The held read crosses a restore marker. Re-open it"));
        }
        self.meta.erasure().erases_above(held.position())
    }

    pub fn erasure_fingerprint(&self) -> [u8; 32] {
        use rtdb_fold_core::erasure::EraseBasis;
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(self.erase_masks().read_fingerprint());
        self.meta.erasure().fingerprint_into(&mut digest);
        digest.finalize().into()
    }
}

/// The lineage erasure masks a read of `root` applies at any cut, for a path that reads events from `root` without a [`crate::read::Read`].
pub fn masks(root: &HeadState) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
    Arc::clone(root.snapshot().lineage_erasures())
}

impl rtdb_fold_core::erasure::EraseBasis for HeadState {
    fn erase_head(&self) -> (rtdb_storage_encoding::coord::Cut, Option<rtdb_storage_encoding::coord::Version>) {
        (self.cut().basis, self.meta.last_restore_marker())
    }
    fn erase_masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> { masks(self) }
}

/// Each table's oldest live row and flushed position, and the batch times' own, judged at `cut`.
fn coverage(database: DatabaseId, live: &LiveIndex, catalog: &BoundedCatalog, cut: Version) -> Result<Coverage> {
    i64::try_from(cut.0)
        .map_err(|_| Anomaly::from_code(crate::errors::HEAD_STEP, "A covered position exceeds the transaction id range"))?;
    let flushed = |table: &TableRef| catalog.flushed(table).map(|flushed| flushed.0);
    let times = Extent {
        oldest: live.batch_times().keys().next().copied(),
        flushed: flushed(&rtdb_fold_core::temporal::time_map::batches_table()),
    };
    let tables: Vec<Extent> = live.oldest_rows().iter()
        .map(|(table, oldest)| Extent { oldest: Some(oldest.0), flushed: flushed(table) })
        .collect();
    Ok(decide(database, times, &tables, cut.0))
}

/// The live index after the record of a file of `table` through `hi`, `None` where nothing leaves it.
/// The rows of `table` leave at once, since its file holds them. So each version is live or in a file and never both, at
/// every head between two records of a group, and a cut that a later writer makes there writes none of them again.
/// The clock and the batch times wait until no table with a live row at or below `hi` lacks a file. A batch time leaves
/// then only where the batch-time table is flushed through its position. A flush cut publishes that table first, so a
/// complete group drops them all. After a group without it the times stay live: they are in no file, the head is still a
/// lawful one to open, and `checkpoint` refuses a root over them until a cut writes them.
fn absorbed(
    database: DatabaseId, live: &LiveIndex, catalog: &BoundedCatalog, table: Option<&TableRef>, hi: Version,
) -> Result<Option<LiveIndex>> {
    let taken = match table {
        Some(table) => match table_leaving(database, catalog.flushed(table).map(|flushed| flushed.0), hi.0) {
            Some(leaving) => live.leave_table(database, table, &leaving)?,
            None => None,
        },
        None => None,
    };
    let rest = taken.as_ref().unwrap_or(live);
    let left = match coverage(database, rest, catalog, hi)?.leaving {
        Some(leaving) => rest.leave(database, leaving)?,
        None => None,
    };
    Ok(left.or(taken))
}

/// Synchronizes `meta`'s compact per-table cold archive summaries onto `snapshot`'s `TrieCatalog`.
/// `ColdArchiveIndex` admits only validated archives, including every restored or imported checkpoint, which its decode
/// refuses as a typed anomaly (see its invariant), so a snapshot never silently loses one and every reader sees the cold
/// runs its head names. A failure here is a breach of that invariant, not a reachable input error.
#[allow(clippy::expect_used, reason = "The index admits only validated archives, and a snapshot without one would hide the cold rows.")]
fn attach_cold_archives(snapshot: Snapshot, meta: &DbHead) -> Snapshot {
    let archives = meta.cold_index().tables();
    if head_step::cold_archives_already_empty(
        archives.is_empty(),
        snapshot.trie_catalog().cold_archives().next().is_none(),
    ) {
        return snapshot;
    }
    let tries = snapshot.trie_catalog().with_cold_archives(archives)
        .expect("a head's cold archive index holds only validated archives");
    snapshot.with_trie_catalog(Arc::new(tries))
}

/// The view of every table of `catalog` whose leaves are resident now, each file under the cap that `meta` gives it.
fn resident_view(catalog: &BoundedCatalog, meta: &DbHead) -> Result<TrieCatalog> {
    let mut view = TrieCatalog::default();
    for table in catalog.tables() {
        if let Some(tries) = catalog.resident_tries(table) {
            view = view.with_live_tries(table.clone(), scan_tries(&tries, meta)?)?;
        }
    }
    Ok(view)
}

/// `catalog` over `registry`, or as it is where the two hold the same registry.
fn with_registry(catalog: BoundedCatalog, registry: TableCatalog) -> Result<BoundedCatalog> {
    if registry == **catalog.table_catalog() { return Ok(catalog); }
    catalog.with_table_catalog(Arc::new(registry))
}

/// The files of `tries` as a scan reads them, each fork ancestor's under the cap `meta` records for it.
fn scan_tries(tries: &TableTries, meta: &DbHead) -> Result<Vec<CatalogTrie>> {
    tries.files().iter().map(|file| {
        let trie = CatalogTrie::published(&file.descriptor)?.with_first(file.first)
            .with_fork_cap(meta.inherited_file_cap(tries.table(), file.capped_at))
            .with_patched_by(file.patched_by.clone());
        Ok(if file.metadata_followed { trie.with_followed_metadata() } else { trie })
    })
        .collect()
}

#[cfg(test)]
mod tests;
