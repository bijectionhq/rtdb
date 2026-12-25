use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::trie::TrieConfig;
use rtdb_typed::bound;
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Version, coord::Cut as Basis, position::{TransactionKey, TxId}},
    rtdb_keys::lineage::LineageKeys,
    rtdb_value::object::ObjectRef, rtdb_value::coord::SpaceId,
};

use rtdb_catalog::{CatalogTrie, TrieCatalog};
use crate::snapshot::Snapshot;
use crate::catalog::{BoundedCatalog, PageCache, TableTries};
use rtdb_catalog::CatalogEvent;
use crate::catalog::CatalogRefusal;
use crate::live::LiveIndex;
use crate::live::coverage::{Coverage, Extent, decide, table_leaving};
use crate::persisted::{AppliedBasis, BasisHead};
use rtdb_catalog::TableCatalog;
use rtdb_value::coord::{DatabaseId, TimedCut as Cut};
use crate::{history::DbHead, meta::HeadLimits};
use crate::history::RestoreRecord;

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

pub use frontier::AppliedFrontier;
pub use rewritten::Rewritten;
pub use row_lookup::{ConsumedRows, ErasedRow, MaskedEvidence, RowEvidence, RowLookup, StoredKeptGroups};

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
        old_manifest_key: &rtdb_blob::key::ObjectKey,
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
    /// Full evidence stays with the journal.
    pub fn captured_at(mut self, at: Version, cut: Option<rtdb_log::scoped_head::RecordedCut>) -> Option<Self> {
        self.basis = self.basis.capture(at, cut)?;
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
        let floor = catalog.fold().read_floor();
        let meta = if crate::history::floor_passes(self.catalog().fold().read_floor(), floor) {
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
            catalog.head_image_with(&crate::BaseHead, &crate::catalog::roots::base_inventory())
        }).await?.with_limits(HeadLimits::default())
    }

    /// `memory` pays for the image as long as a head derived from this one lives.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn install_with(
        root: ObjectRef, store: &Arc<UnitStore>, cache: Arc<PageCache>, live: LiveIndex, lineage_keys: LineageKeys,
        codec: &'static dyn crate::HeadExtension, memory: Option<Arc<crate::catalog::HeadMemory>>,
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
        &self, placements: &std::collections::BTreeMap<rtdb_value::id::TableRef, rtdb_value::id::PlacementClass>,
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

    /// This head as a reader sees it under `erased`. The held copies that no closing record keeps yet are hidden, as if their
    /// unit were closed: no reader takes one for held (spec/erasure.allium `UnfinishedCopiesAreHidden`). Every head that serves
    /// a read goes through here. A writer decides on its own head, where it finds them.
    pub fn for_readers(&self, erased: Arc<rtdb_fold_core::erasure::LineageErasures>) -> Self {
        let Some(open) = self.meta.open_held_copies() else { return self.with_lineage_erasures(erased) };
        let mut masks = (*erased).clone();
        masks.close_units([open.unit], rtdb_value::timestamp::Timestamp::MAX);
        self.with_lineage_erasures(Arc::new(masks))
    }

    /// This head as a read at `cut` sees it. Where an erase wrote its held copies in several records and `cut` lies between
    /// them, the copies are hidden, all or none, as they were for every reader there before the erase closed. The answer is that
    /// of the last position before the first copy and tells nobody of the copies (spec/erasure.allium
    /// `UnfinishedCopiesAreHidden`). Every head that is read at an earlier cut goes through here.
    ///
    /// Read no later cut under it: the copies would be hidden where they are final.
    pub fn read_at(&self, cut: rtdb_value::coord::Version) -> std::borrow::Cow<'_, Self> {
        let erased = self.snapshot().lineage_erasures();
        let mut hidden = self.meta.held_copies_hidden_at(cut).filter(|unit| !erased.closes_in_memory(unit)).peekable();
        if hidden.peek().is_none() { return std::borrow::Cow::Borrowed(self); }
        let mut masks = (**erased).clone();
        masks.close_units(hidden, rtdb_value::timestamp::Timestamp::MAX);
        std::borrow::Cow::Owned(self.with_lineage_erasures(Arc::new(masks)))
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
        &self,
        reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
        ledgers: rtdb_fold_core::erasure::LedgerMark,
    ) -> Self {
        self.clone().with_snapshot(self.snapshot().clone().with_erasure_reader(reader, ledgers))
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
        next.with_catalog(Arc::new(image.with_published(through, window, pin)))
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
    pub fn restored(&self, restore: RestoreRecord) -> Result<Self> {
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

    /// Installs the cover recorded on a restore after the owner has been rewound to the selected cut.
    pub fn with_restored_custody_edep(self, marker: Version, sections: &rtdb_history::Entry) -> Result<Self> {
        let cover = sections.decode_section::<crate::history::custody_edep::CustodyEdep>()?;
        let meta = self.meta.with_edep_at(marker, cover.map(|section| section.0))?;
        Ok(self.with_meta(Arc::new(meta)))
    }

    pub fn with_census(self, census: crate::census::CensusFold) -> Self {
        let meta = Arc::new(self.meta.as_ref().clone().with_census_fold(census));
        self.replacing_meta(meta)
    }

    pub fn with_edited_census(self, at: u64, census: crate::census::CensusFold) -> Result<Self> {
        let meta = Arc::new(self.meta.as_ref().clone().with_edited_census(at, census)?);
        Ok(self.replacing_meta(meta))
    }

    pub async fn read_census_snapshot(&self, digest: rtdb_value::hash::Digest) -> Result<crate::census::CensusFold> {
        let database = uuid::Uuid::from_bytes(self.cut().basis.database_id());
        self.catalog().read_census_snapshot(database, digest).await
    }

    pub async fn load_restore_census(
        &self, restore: &RestoreRecord, snapshot: &crate::sections::CensusSnapshot,
    ) -> Result<crate::census::CensusFold> {
        let census = self.read_census_snapshot(snapshot.base_digest()?).await?;
        if census.aggregate().register() != self.meta.census_register() || census.time() != restore.cap
            || restore.marker_commit != Some(census.moment_time())
        {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted restore census disagrees with the restored cut or register"));
        }
        Ok(census)
    }

    /// The census of the cut a capped birth inherits, `None` where the fold already is this database's own.
    /// The parent's fold counts rows the cap hides and misses rows the parent changed after the cut. A row that the parent
    /// erased after the cut is counted until the record of that mask.
    pub async fn birth_census(
        &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Option<BirthCensus>> {
        let owed = self.meta.census_fold();
        let Some(cut) = owed.deferred_boundary() else { return Ok(None) };
        let mut census = crate::persisted::rebuild_census(self, buffers, memory, cut, self.meta.census_register().clone()).await?;
        let mut gone = 0;
        if let Some(parent) = self.meta.ancestors().first() {
            let emptied = crate::persisted::count_rows_erased_after(self, buffers, memory, cut, parent.database_id, &mut census).await?;
            for (table, rows) in emptied {
                if self.counts_ended_rows(buffers, &table).await? { gone += rows; }
            }
        }
        census.start_moments(owed.moment_time());
        Ok(Some(BirthCensus { census, gone }))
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
            census.aggregate().register() == self.meta.census_register(),
        ) {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted birth census disagrees with the inherited cut or register"));
        }
        Ok(census)
    }

    pub async fn load_edited_census(
        &self, previous: u32, declaration: &rtdb_format::census::CensusRegister,
        snapshot: &crate::sections::CensusSnapshot,
    ) -> Result<crate::census::CensusFold> {
        if !head_step::census_edit_version_advances(self.meta.census_register().version(), previous, declaration.version()) {
            return Err(Anomaly::from_code(crate::errors::REGISTER_VERSION, "A census edit must advance the active register version"));
        }
        let census = self.read_census_snapshot(snapshot.base_digest()?).await?;
        if !head_step::edited_census_matches(
            census.aggregate().register() == declaration,
            census.time() == self.meta.census_fold().time(),
        ) {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted register census disagrees with the cut or declaration"));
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

    /// The last version at which an erase whose ledger entry is retired can have taken effect, if a restore to `cut` can undo
    /// its wake ([`loses_names`](rtdb_history::row_deadline::restored_wake::loses_names)). The restore reads the rows that the
    /// masks left in the ledger.
    pub fn unnamed_erase_after(&self, cut: Version) -> Option<Version> {
        self.erases_named_from(|_| false).filter(|unnamed| rtdb_history::row_deadline::restored_wake::loses_names(cut.0, unnamed.0))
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

    /// Whether the projected source mask removes the row named by an existing deadline slot.
    pub fn deadline_row_removed_by_mask(
        &self, row: &rtdb_history::row_deadline::RowAddress, masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<bool> {
        if !masks.inherits_erase_of(&row.table) { return Ok(false); }
        let Some(masks) = masks.table(&row.table) else { return Ok(false); };
        Ok(self.meta.census_fold().removes_visible_row(self.deadline_row_ids(row)?, masks))
    }

    fn deadline_row_ids(
        &self, row: &rtdb_history::row_deadline::RowAddress,
    ) -> Result<(rtdb_value::id::Iid, rtdb_value::id::Iid)> {
        let keys = self.snapshot().lineage_keys();
        let id = rtdb_value::id::EntityId::Binary(row.row_key.clone());
        let iid = crate::live::row_iid(keys, &row.table, self.snapshot().placement(&row.table), &id, None)?;
        let table = crate::census::table_id(keys, &row.table);
        Ok((table, iid))
    }

    pub async fn load_lineage_mask_census(
        &self, snapshot: &crate::sections::CensusSnapshot, masks: &rtdb_fold_core::erasure::LineageErasures,
    ) -> Result<crate::census::CensusFold> {
        let digest = snapshot.base_digest()?;
        let census = self.read_census_snapshot(digest).await?;
        let before = self.meta.census_fold();
        if !head_step::lineage_mask_census_matches(
            census.aggregate().register() == before.aggregate().register(),
            census.time() == before.time(),
            census.moment_time().0,
            before.moment_time().0,
        ) {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The lineage mask census disagrees with the cut or register"));
        }
        let derived = self.census_for_lineage_masks(census.moment_time(), masks)?;
        if let Err(mismatch) = BoundedCatalog::check_census_digest(&derived, digest) {
            return self.census_despite_a_redefined_table(census, derived)?.ok_or_else(|| self.naming_forgotten_drops(mismatch));
        }
        Ok(derived)
    }

    /// The `derived` census, where a table that one commit dropped and defined again explains all that the `recorded` one
    /// differs in, and `None` otherwise. An earlier build kept counting the rows of the earlier table, and a later one ends
    /// that count when it opens the database. So the two may weigh those rows for different times, and nothing else.
    fn census_despite_a_redefined_table(
        &self, mut recorded: crate::census::CensusFold, mut derived: crate::census::CensusFold,
    ) -> Result<Option<crate::census::CensusFold>> {
        let keys = self.snapshot().lineage_keys();
        let redefined: BTreeMap<_, _> = self.meta.definitions().redefined_as_dropped()
            .map(|(table, _)| (table, crate::census::table_id(keys, table))).collect();
        if redefined.is_empty() { return Ok(None); }
        recorded.end_earlier_tables(self.redefined_generations())?;
        derived.end_earlier_tables(self.redefined_generations())?;
        if !recorded.same_but_for_moments_of(&derived, &redefined) { return Ok(None); }
        tracing::warn!(database = %uuid::Uuid::from_bytes(self.cut().basis.database_id()), tables = redefined.len(),
            "A signed census weighs the rows of a table that one commit dropped and defined again for another time than this replay");
        Ok(Some(derived))
    }

    /// `mismatch`, with what an operator can do where the history of a table no longer shows how its older drops were done.
    /// Then nothing tells a census that an earlier build signed over such a table from a damaged one, so it stays refused.
    fn naming_forgotten_drops(&self, mismatch: Anomaly) -> Anomaly {
        let tables: Vec<_> = self.meta.definitions().with_forgotten_drops().map(ToString::to_string).collect();
        if tables.is_empty() { return mismatch; }
        Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, format!(
            "The census root disagrees with the applied predecessor. The definition history of {} no longer holds every drop. If one \
             commit dropped and defined such a table again, a build before 6bc7a2f5c2 can have signed this census by its own count. \
             Then open the database with that build, or fork its parent anew. The release notes say what each of them keeps",
            tables.join(", "),
        ))
    }

    /// Each table that one commit dropped and defined again, by its census id, with the position of that commit.
    fn redefined_generations(&self) -> impl Iterator<Item = (rtdb_value::id::Iid, u64)> + '_ {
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

    pub async fn census_at_restore(
        &self, restore: &RestoreRecord, at: Timestamp, buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
        memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<crate::census::CensusFold> {
        let restored = self.restored(restore.clone())?;
        let cut = Cut { basis: Basis::new(self.cut().basis.database_id(), restore.position), system_time: restore.cap };
        let mut census = crate::persisted::rebuild_census(&restored, buffers, memory, cut, self.meta.census_register().clone()).await?;
        let before = self.meta.census_fold();
        census.restore_moments(before, at)?;
        Ok(census)
    }

    pub async fn rebuild_census_register(
        &self, previous: u32, declaration: rtdb_format::census::CensusRegister, at: Timestamp,
        buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<crate::census::CensusFold> {
        if !head_step::census_edit_version_advances(self.meta.census_register().version(), previous, declaration.version()) {
            return Err(Anomaly::from_code(crate::errors::REGISTER_VERSION, "A census edit must advance the active register version"));
        }
        let cut = Cut { system_time: self.meta.census_fold().time(), ..self.cut() };
        let mut census = crate::persisted::rebuild_census(self, buffers, memory, cut, declaration).await?;
        census.start_moments(at.max(self.meta.census_fold().moment_time()));
        Ok(census)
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
        seed: rtdb_value::id::StatsSeed,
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
    pub fn check_answer_erasure(&self, erasure: &rtdb_typed::recorded_answer::AnswerErasure, at: Version) -> Result<()> {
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
        &self, held: rtdb_value::coord::Cut, restore: Option<Version>,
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

impl rtdb_fold_core::erasure::EraseBasis for HeadState {
    fn erase_head(&self) -> (rtdb_value::coord::Cut, Option<rtdb_value::coord::Version>) {
        (self.cut().basis, self.meta.last_restore_marker())
    }
    fn erase_masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> { crate::read::masks(self) }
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
mod tests {
    use rtdb_store::ObjectRead;
    use std::collections::BTreeMap;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_catalog::{PublishRecord, proto::publication};
    use rtdb_format::table_keys::TrieKey;
    use {
        rtdb_value::{id::EntityId, time::Interval, logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value, coord::Version},
        rtdb_value::object::{ObjectName, ObjectRef}, rtdb_catalog::publish::Publication,
    };

    use super::*;
    use crate::live::{StagedWrite, TableWrite};
    use crate::live::IndexBatch;

    /// Publishes `bytes` as the unit `key`, sealed, and answers what was stored.
    async fn put_unit(store: &Arc<UnitStore>, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes) -> rtdb_unit_store::StoredUnit {
        let name = rtdb_unit_store::unit_name::UnitName::new(key.clone()).unwrap();
        store.put_unit(&name, &rtdb_layout::FIXED, bytes).await.unwrap()
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }
    fn other() -> TableRef { TableRef::new("public", "other") }
    fn registry() -> TableCatalog {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        empty(&store).catalog().table_catalog().with_entries_for([docs(), other()]).unwrap()
    }

    fn event(table: &TableRef, id: i64) -> StoredEvent {
        StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_keys::memory::lineage_keys().table(table).of(&EntityId::Integer(id)),
            system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None }
    }

    fn put(live: &LiveIndex, table: &TableRef, id: i64, memory: &Arc<MemoryBudget>) -> LiveIndex {
        let batch = IndexBatch::copy_events(&[event(table, id)], &StructFields::new(), memory).unwrap();
        let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id) };
        let staged = StagedWrite::new(key, live.latest_completed_tx(), BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
        live.apply(&staged).unwrap()
    }

    /// The `Publish` of `table`'s level-0 file `seq` holding the rows of `(0, hi]`.
    fn flush(table: TableRef, hi: u64, seq: u64) -> CatalogEvent {
        let (output, descriptor) = file(hi, seq);
        let publication = Publication { table_oid: registry().entry(&table).unwrap().oid, base: rtdb_value::coord::Lsn(0), inputs: vec![], tail: Some((Version(0), Version(hi))), outputs: vec![output],
            absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap())
    }

    fn file(hi: u64, seq: u64) -> (ObjectRef, publication::File) {
        let output = ObjectRef { name: allocated(seq), digest: [seq as u8; 32] };
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject { sealed: None, name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
            metadata: Some(publication::PhysicalObject { sealed: None,
                name: Some(ObjectName { seq: seq + 100, ..output.name }.into()),
                sha256: Some(vec![1; 32]),
                length: Some(32),
                version: None,
            }),
            trie_key: Some(TrieKey::l0(Version(hi)).unwrap().to_string()),
            ..Default::default()
        };
        (output, descriptor)
    }

    fn empty(store: &Arc<UnitStore>) -> HeadState { empty_with(store, PageCache::new(MemoryBudget::new(1 << 20))) }

    fn empty_with(store: &Arc<UnitStore>, cache: Arc<PageCache>) -> HeadState {
        HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), store, cache, TrieConfig::default(), rtdb_keys::memory::lineage_keys())
    }

    #[test]
    fn an_aligned_head_with_no_owner_roots_holds_the_full_history() {
        let store = rtdb_unit_store::memory::writer();
        assert!(empty(&store).holds_full_history());
    }

    fn flushed_head(store: &Arc<UnitStore>) -> (HeadState, HeadState) {
        let memory = MemoryBudget::new(1 << 24);
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
        let empty = empty(store);
        let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
        let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
        let first = head.step(Version(3), &flush(docs(), 2, 10)).unwrap();
        (first.clone(), first.step(Version(4), &flush(other(), 2, 11)).unwrap())
    }

    #[test]
    fn write_candidates_follow_live_absorbed_and_private_rows_independently() {
        let store = rtdb_unit_store::memory::writer();
        let (first, both) = flushed_head(&store);
        for head in [&first, &both] {
            assert!(head.may_have_written_since(&other(), Version(1)));
            assert!(!head.may_have_written_since(&other(), Version(2)));
            assert!(head.may_have_written_since(&docs(), Version(1)));
            assert!(!head.may_have_written_since(&docs(), Version(2)));
        }
        let memory = MemoryBudget::new(1 << 20);
        let live = put(both.live(), &other(), 3, &memory);
        let segments = BTreeMap::from([(other(), Arc::clone(live.tables().get(&other()).unwrap()))]);
        let snapshot = both.snapshot().with_transaction_segments(live.latest_completed_tx().unwrap(), &segments).unwrap();
        let staged = both.clone().with_snapshot(snapshot);
        assert!(Arc::ptr_eq(both.catalog(), staged.catalog()));
        assert!(staged.may_have_written_since(&other(), Version(2)));
        assert!(!staged.may_have_written_since(&docs(), Version(2)));
    }

    #[test]
    fn refreshing_statistics_preserves_staged_index_declarations() {
        let store = rtdb_unit_store::memory::writer();
        let (_, head) = flushed_head(&store);
        let declaration = rtdb_format::derived::IndexDeclaration {
            table: docs(),
            name: "body_search".into(),
            kind: rtdb_format::derived::KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation: 7,
            spec: br#"{"analyzer":"simple","history":false}"#.to_vec(),
        };
        let snapshot = head.snapshot().with_index_declaration(declaration.clone()).unwrap();
        let staged = head.with_snapshot(snapshot).captured_at(Version(7), Some(Default::default())).unwrap();
        assert!(!staged.snapshot().column_sketches(&docs()).unwrap().is_empty());
        let tables = staged.catalog().table_catalog().without_sketches(&docs());
        let refreshed = staged.with_statistics_of(staged.catalog().with_table_catalog(Arc::new(tables)).unwrap());
        assert_eq!(refreshed.applied_version(), Version(7));
        assert_eq!(refreshed.basis_head(), staged.basis_head());
        assert!(refreshed.snapshot().column_sketches(&docs()).unwrap().is_empty());
        assert_eq!(refreshed.snapshot().table_catalog().index_declaration(&docs(), "body_search"), Some(&declaration));
    }

    #[test]
    fn a_flush_is_visible_to_scans_and_each_table_leaves_the_live_index_with_its_own_file() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (first, both) = flushed_head(&store);
        assert_eq!(first.snapshot().trie_entries(&docs()).unwrap().len(), 1);
        assert_eq!(first.live().row_count(), 1, "the other table's rows stay live until its own Publish is folded");
        assert_eq!(first.live().table_segments(&docs()).count(), 0, "a published row is in its file alone");
        assert_eq!(first.live().table_segments(&other()).count(), 1);
        assert_eq!(first.live().flushed(), None, "the clock waits for the whole group");
        assert_eq!(first.live().batches().len(), 2);
        assert_eq!(both.snapshot().trie_entries(&docs()).unwrap().len(), 1);
        assert_eq!(both.snapshot().trie_entries(&other()).unwrap().len(), 1);
        assert_eq!(both.live().row_count(), 0);
        assert_eq!(both.live().flushed().map(|key| key.tx_id), Some(TxId(2)));
    }

    /// A writer stopped after one of two tables. The next one writes again and cuts there: its cut holds the new row of the
    /// published table and not the row that the table's file has.
    #[test]
    fn a_cut_after_part_of_a_group_freezes_no_published_row() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let (first, _) = flushed_head(&store);
        let live = put(first.live(), &docs(), 5, &memory).seal_merged().unwrap();
        let hi = TransactionKey { tx_id: TxId(5), system_time: Timestamp(5) };
        let frozen = live.freeze(hi).unwrap();
        let rows = frozen.tables().map(|(table, rows)| {
            let ids = rows.batches().flat_map(|batch| batch.headers()).map(|row| row.system_from.0).collect::<Vec<_>>();
            (table.clone(), ids)
        }).collect::<BTreeMap<_, _>>();
        assert_eq!(rows, BTreeMap::from([(docs(), vec![5]), (other(), vec![2])]));
        let tail = |table: &TableRef| live.tail_tables(table, TxId(5)).iter().map(|rows| rows.row_count()).sum::<u32>();
        assert_eq!((tail(&docs()), tail(&other())), (1, 1), "the statistics count the rows that the new file holds");
    }

    #[test]
    fn a_tables_rows_leave_alone_at_a_whole_segment_of_their_own_database() {
        let memory = MemoryBudget::new(1 << 24);
        let (own, foreign) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
        let new = LiveIndex::new(None, TrieConfig::default());
        let open = put(&put(&put(&new, &docs(), 1, &memory), &other(), 2, &memory), &docs(), 3, &memory);
        let split = table_leaving(own, Some(2), 2).unwrap();
        assert!(open.leave_table(own, &docs(), &split).is_err(), "the row at 3 is in no file");
        let whole = table_leaving(own, Some(3), 3).unwrap();
        assert!(open.leave_table(foreign, &docs(), &whole).is_err());
        let later = put(&open.seal(), &docs(), 4, &memory);
        let left = later.leave_table(own, &docs(), &whole).unwrap().expect("the file holds two rows");
        let rows = |live: &LiveIndex, table| live.table_segments(&table).map(|segment| segment.row_count()).sum::<u32>();
        assert_eq!((left.row_count(), rows(&left, docs()), rows(&left, other())), (2, 1, 1));
        assert!(left.leave_table(own, &docs(), &whole).unwrap().is_none(), "rows leave once");
    }

    /// `flush_cut` publishes the batch-time table first. A log whose group lacks that row must not lose the times: no
    /// file holds them. They stay readable, they keep a root refused, and the next cut writes them.
    #[test]
    fn a_group_without_its_batch_times_absorbs_the_rows_and_keeps_the_times() {
        use rtdb_fold_core::temporal::time_map::{TimeLookup, batches_table};
        use crate::live::coverage::{Cover, Group};

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let hi = TransactionKey { tx_id: TxId(2), system_time: Timestamp(2) };
        let (first, both) = flushed_head(&store);
        assert_eq!(first.live().owed_times(), None, "nothing is absorbed yet");
        assert_eq!((both.live().row_count(), both.live().flushed()), (0, Some(hi)));
        assert_eq!(both.live().batch_times().keys().copied().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(both.live().lookup_batch_time(2, 1), TimeLookup::Live { position: 1, time: Timestamp(1) });
        assert_eq!(both.live().indexed_batch(2), Some(Some((2, Timestamp(2)))));

        assert_eq!(both.live().owed_times(), Some(hi));
        assert_eq!(first.coverage(Version(2)).unwrap().root, Cover::RowsLive);
        let empty_group = both.coverage(Version(2)).unwrap();
        assert_eq!(empty_group.group, Group { times: true, tables: Vec::new() }, "a cut with no row still owes the times");
        assert_eq!((empty_group.root, empty_group.leaving.map(|leaving| leaving.timed())), (Cover::TimesLive, Some(0)));
        let owed = both.live().freeze(hi).unwrap();
        assert!(owed.is_empty());
        assert_eq!(owed.batches().keys().copied().collect::<Vec<_>>(), [1, 2]);

        let written = both.step(Version(5), &flush(batches_table(), 2, 12)).unwrap();
        assert!(written.live().batch_times().is_empty());
        assert!(written.live().batches().is_empty());
        assert_eq!((written.live().flushed(), written.live().owed_times()), (Some(hi), None));
        assert!(matches!(written.coverage(Version(4)).unwrap().root, Cover::Complete(covered) if covered.through() == 4));
    }

    #[test]
    fn a_rebuilt_root_is_refused_when_its_walk_dropped_one_live_row() {
        use rtdb_catalog::rebuild_account::{RebuildAccount, RebuildScope, RebuildTally};
        use rtdb_fold_core::temporal::time_map::{batches_columns, batches_table};

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &docs(), 2, &memory).seal();
        let empty = empty(&store);
        let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
        let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
        let rows = |table: TableRef, columns: StructFields<LogicalType>, events: Vec<StoredEvent>| {
            events.into_iter().fold(crate::live::LiveTable::new(table, TrieConfig::default()), |rows, event| {
                let copied = IndexBatch::copy_events(std::slice::from_ref(&event), &columns, &memory).unwrap();
                rows.append(&TableWrite::new(columns.clone(), Some(copied)), event.system_from).unwrap()
            })
        };
        let times = rows(batches_table(), batches_columns(), head.live().batches().iter()
            .map(|(&at, batch)| crate::persisted::batch_time_event(at, batch).unwrap()).collect());
        let whole = |held: u64| {
            let tally = (0..held).fold(RebuildTally::default(), |tally, _| tally.keeping());
            RebuildAccount::over(1).settle(&tally, &RebuildScope { filtered: false, receipts: false }, held).unwrap()
        };
        let covered = |ids: &[i64], timed: bool| {
            let mut rewritten = Rewritten::new(&head, Version(2));
            if timed { rewritten.wrote(&times, 2, whole(2), &memory).unwrap(); }
            if !ids.is_empty() {
                let written = rows(docs(), StructFields::new(), ids.iter().map(|&id| event(&docs(), id)).collect());
                rewritten.wrote(&written, i64::from(written.row_count()), whole(u64::from(written.row_count())), &memory).unwrap();
            }
            rewritten.covered().map(|covered| covered.through())
        };
        assert_eq!(covered(&[1, 2], true), Some(2));
        assert_eq!(covered(&[2], true), None, "the table was visited, and its first row is in no file");
        assert_eq!(covered(&[1, 3], true), None, "as many rows as are live, and not the live ones");
        assert_eq!(covered(&[], true), None, "the table was never written");
        assert_eq!(covered(&[1, 2], false), None, "no file holds the batch times");
        let short = Rewritten::new(&head, Version(2)).wrote(&times, 1, whole(2), &memory).unwrap_err();
        assert_eq!(short.code, crate::errors::REBUILT_SHORT);
        let unwritten = Rewritten::new(&head, Version(2)).wrote(&times, 2, whole(3), &memory).unwrap_err();
        assert_eq!(unwritten.code, crate::errors::REBUILT_UNACCOUNTED, "one row was kept and is in no file");
    }

    #[test]
    fn a_group_that_opens_with_its_batch_times_drops_them_with_the_rows() {
        use rtdb_fold_core::temporal::time_map::batches_table;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
        let empty = empty(&store);
        let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
        let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
        let timed = head.step(Version(3), &flush(batches_table(), 2, 12)).unwrap();
        let partial = timed.step(Version(4), &flush(docs(), 2, 10)).unwrap();
        for head in [&timed, &partial] {
            assert_eq!(head.live().batch_times().len(), 2, "the group is not complete");
            assert_eq!(head.coverage(Version(2)).unwrap().root, crate::live::coverage::Cover::RowsLive);
        }
        assert_eq!((timed.live().row_count(), partial.live().row_count()), (2, 1));
        let whole = partial.step(Version(5), &flush(other(), 2, 11)).unwrap();
        assert_eq!((whole.live().row_count(), whole.live().batch_times().len()), (0, 0));
    }

    #[test]
    fn restore_requires_flushed_rows_and_caps_each_resident_table() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (first, both) = flushed_head(&store);
        let head = Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(2) };
        let meta = Arc::new(both.meta.advance(head).unwrap());
        let first = first.replacing_meta(Arc::clone(&meta));
        let both = both.replacing_meta(meta);
        let restore = RestoreRecord { position: 1, cap: Timestamp(1), marker_commit: Some(Timestamp(1 + 1_000)), at: 5, through: 4, root: [9; 32], kept: None, scope_change: None, previous_marker: None };

        assert_eq!(first.restored(restore.clone()).unwrap_err().code, crate::errors::RESTORE_UNFLUSHED);

        let restored = both.restored(restore).unwrap();
        assert_eq!(restored.catalog().at(), Version(5));
        let indexes = restored.snapshot().trie_catalog().restoring_indexes();
        for table in [docs(), other()] {
            assert_eq!(indexes.table(&table), 1);
            assert_eq!(restored.snapshot().trie_entries(&table).unwrap()[0].fork_cap, Some(rtdb_catalog::ForkCap { at: 5, position: 1, system_time: Timestamp(1), valid_time: None }));
        }
    }

    #[test]
    fn a_scanned_file_carries_its_first_position_so_a_change_feed_skips_files_ending_before_it() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (first, _) = flushed_head(&store);
        let [trie] = first.snapshot().trie_entries(&docs()).unwrap()[..] else { panic!("one flushed file") };
        assert_eq!(trie.first, Some(Version(1)), "the file holds the rows of its tail, (0, 2]");
        assert_eq!(first.snapshot().trie_entries_covering(&docs(), Version(0), Version(2)).unwrap().len(), 1);
        assert!(first.snapshot().trie_entries_covering(&docs(), Version(2), Version(9)).unwrap().is_empty(), "the file ends at the feed's start");
        assert!(first.snapshot().trie_entries_covering(&docs(), Version(1), Version(1)).unwrap().is_empty());
        let later = (*trie).clone().with_first(Version(2));
        assert!(!later.covers(Version(0), Version(1)));
        assert!(later.covers(Version(0), Version(2)));
    }

    /// A successor that reads every file's metadata under its data object's name, so a test sees which descriptor a
    /// view holds.
    #[derive(Debug)]
    struct Followed;

    #[async_trait::async_trait]
    impl rtdb_catalog::Successors for Followed {
        async fn follow(&self, file: &Arc<publication::File>) -> Result<rtdb_catalog::FollowedFile> {
            let mut followed = file.as_ref().clone();
            followed.metadata.as_mut().expect("a metadata object").name = followed.data.as_ref().and_then(|data| data.name.clone());
            Ok(rtdb_catalog::FollowedFile::unpatched(&Arc::new(followed)))
        }
    }

    /// Whether `head`'s view names a file of `docs` as published, past its successor.
    fn reads_unfollowed(head: &HeadState) -> bool {
        head.snapshot().trie_entries(&docs()).unwrap().iter().any(|trie| trie.metadata_file.name != trie.data.name)
    }

    #[test]
    fn captured_source_masks_use_the_common_prefix_and_rebind_at_reflection() {
        use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures, Slot};
        use rtdb_value::id::Iid;

        let store = rtdb_unit_store::memory::writer();
        let (root, parent, child) = ([1; 16], [2; 16], [3; 16]);
        let table = docs();
        let (whole, exact) = (Iid([10; 16]), Iid([11; 16]));
        let time = Timestamp(50);
        let mark = |version| EraseMark { time, version, ordinal: 1 };
        let mut ledger = LineageErasures::default();
        ledger.record_boundaries(root, &ErasedSubjects {
            t_e: time, version: 9,
            tables: BTreeMap::from([(table.clone(), BTreeMap::from([(whole, 0)]))]),
            versions: BTreeMap::from([(table.clone(), BTreeMap::from([(exact, [mark(4), mark(5)].into())]))]),
        });
        let mut masks = LineageErasures::default();
        masks.extend_inherited(&ledger);
        let parent_head = DbHead::genesis(parent).with_ancestors(root, 4, &DbHead::genesis(root));
        let child_head = DbHead::genesis(child).with_ancestors(parent, 5, &parent_head);
        let head = empty(&store).with_meta(Arc::new(child_head)).with_lineage_erasures(Arc::new(masks));
        let slot = |head: &HeadState, iid, version| head.snapshot().lineage_erasures().slot(&table, iid, time, version, 1);
        assert_eq!(slot(&head, exact, 4), Some(Slot::Tombstone));
        assert_eq!(slot(&head, exact, 5), None);
        assert_eq!(slot(&head, whole, 7), Some(Slot::Erased));
        let reflected = Arc::new(head.meta.record_lineage_masks(Version(7), &[(root, 9)]));
        let head = head.with_meta(reflected);
        assert_eq!(slot(&head, whole, 6), Some(Slot::Erased));
        assert_eq!(slot(&head, whole, 7), None);
    }

    #[tokio::test]
    async fn binding_a_successor_scope_reopens_even_cached_files_through_that_scope() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, cached) = flushed_head(&store);
        assert!(reads_unfollowed(&cached));

        let scoped = cached.following(Arc::new(Followed));
        assert_eq!(scoped.unresident([&docs()]), [docs()]);
        let resolved = scoped.make_resident(&[docs()]).await.unwrap();
        assert_eq!(resolved.snapshot().trie_entries(&docs()).unwrap().len(), 1);
        assert!(!reads_unfollowed(&resolved));
    }

    /// An erase as a patch of it is named: its issuer and its position in the issuer's ledger.
    const ERASE: ([u8; 16], Version) = ([7; 16], Version(9));

    /// A successor whose every file is read through the patch of [`ERASE`].
    #[derive(Debug)]
    struct Patched;

    #[async_trait::async_trait]
    impl rtdb_catalog::Successors for Patched {
        async fn follow(&self, file: &Arc<publication::File>) -> Result<rtdb_catalog::FollowedFile> {
            Ok(rtdb_catalog::FollowedFile { file: Arc::clone(file), patched_by: [ERASE].into() })
        }
    }

    /// The masks of a read admitted once the erases `held` were in their ledgers.
    fn masks_of(held: &[([u8; 16], Version)]) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
        let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
        for &(issuer, version) in held {
            masks.record_boundaries(issuer, &rtdb_fold_core::erasure::ErasedSubjects {
                t_e: Timestamp(50), version: version.0, tables: BTreeMap::new(), versions: BTreeMap::new(),
            });
        }
        Arc::new(masks)
    }

    fn outrun<T>(read: Result<T>) -> bool {
        read.err().is_some_and(|error| error.code == rtdb_fold_core::errors::ERASED_SINCE_BASIS)
    }

    #[test]
    fn a_read_refuses_a_table_of_which_one_file_shows_an_erase_that_its_masks_miss() {
        let earlier = ([7; 16], Version(8));
        for patched in [[true, false], [false, true]] {
            let tries = [(1, 10), (2, 11)].into_iter().zip(patched).map(|((hi, seq), patched)| {
                let trie = CatalogTrie::published(&file(hi, seq).1).unwrap().with_first(Version(hi));
                if patched { trie.with_patched_by([ERASE].into()) } else { trie }
            });
            let tries = rtdb_catalog::TrieCatalog::default().with_live_tries(docs(), tries).unwrap();
            let snapshot = Snapshot::new(Arc::new(tries), Arc::default(), Arc::new(LiveIndex::new(None, TrieConfig::default())),
                rtdb_keys::memory::lineage_keys());
            assert_eq!(snapshot.trie_entries(&docs()).unwrap().len(), 2, "no masks were admitted to the head that a replay folds");

            let older = snapshot.clone().with_lineage_erasures(masks_of(&[earlier]));
            assert!(outrun(older.trie_entries(&docs())));
            assert!(outrun(older.trie_entries_covering(&docs(), Version(0), Version(2))));
            assert!(outrun(older.without_masks().trie_entries(&docs())), "a caller that masks its rows itself reads the same files");
            let none = snapshot.clone().with_lineage_erasures(rtdb_fold_core::erasure::LineageErasures::none());
            assert!(outrun(none.trie_entries(&docs())), "masks that hold nothing were admitted as well");

            let held = snapshot.with_lineage_erasures(masks_of(&[earlier, ERASE]));
            assert_eq!(held.trie_entries(&docs()).unwrap().len(), 2);
            assert_eq!(held.without_masks().trie_entries(&docs()).unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn a_resident_head_carries_the_erases_that_its_files_were_followed_through() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, cached) = flushed_head(&store);
        for (masks, refuses) in [(masks_of(&[]), true), (masks_of(&[ERASE]), false)] {
            let head = cached.following(Arc::new(Patched)).with_lineage_erasures(masks).make_resident(&[docs()]).await.unwrap();
            assert_eq!(outrun(head.snapshot().trie_entries(&docs())), refuses);
            assert_eq!(outrun(head.without_masks().snapshot().trie_entries(&docs())), refuses);
        }
    }

    #[tokio::test]
    async fn a_cold_run_is_refused_like_a_hot_file() {
        let space = rtdb_value::coord::SpaceId([3; 32]);
        let file = file(2, 10).1;
        let run = rtdb_catalog::ColdRunEntry {
            source: Some(rtdb_catalog::ColdSource {
                descriptor: file.descriptor_body(), source_catalog: space, producer: space, admitted: Version(2), sections_view: None,
            }),
            ..rtdb_catalog::ColdRunEntry::from_catalog_trie(&CatalogTrie::published(&file).unwrap().with_first(Version(1)),
                Timestamp(1), Timestamp(2), Timestamp(1), Timestamp(2), None, Version(0)).unwrap()
        };
        let mut snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys());
        snapshot.cold_successors = Arc::new(Patched);
        for (masks, refuses) in [(masks_of(&[]), true), (masks_of(&[ERASE]), false)] {
            let snapshot = snapshot.clone().with_lineage_erasures(masks);
            assert_eq!(outrun(crate::persisted::cold_run_trie(&snapshot, &docs(), &run).await), refuses);
        }
    }

    #[tokio::test]
    async fn a_view_after_a_publish_step_never_reads_a_file_past_its_successors() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let live = put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory).seal();
        let empty = empty(&store);
        let catalog = empty.catalog().with_allocations_of(&registry()).unwrap().with_successors(Arc::new(Followed));
        let head = HeadState::from_parts(catalog, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
        let stepped = head.step(Version(3), &flush(docs(), 1, 10)).unwrap();
        assert!(!reads_unfollowed(&stepped), "the step does not put the unfollowed file in the view");
        let restored = HeadState::from_parts((**stepped.catalog()).clone(), Arc::clone(&stepped.meta), LiveIndex::new(None, TrieConfig::default()),
            rtdb_keys::memory::lineage_keys()).unwrap();
        assert!(!reads_unfollowed(&restored), "nor does a head rebuilt from the stepped catalog");
        let resident = stepped.make_resident(&[docs()]).await.unwrap();
        assert_eq!(resident.snapshot().trie_entries(&docs()).unwrap().len(), 1, "a resident head reads the file");
        assert!(!reads_unfollowed(&resident), "through its successor");
        let [trie] = resident.snapshot().trie_entries(&docs()).unwrap()[..] else { panic!("one resident file") };
        let metadata = &trie.metadata_file;
        assert!(metadata.view.is_none());
        assert_eq!(trie.owner_view(), rtdb_format::derived::OwnerView::Patched { metadata_key: metadata.key.to_string() });
    }

    /// The fold keeps a descriptor without the length of its data, and only the view asks for it. Before, a head that follows
    /// successors folded such a record, and the next read of the table was the first to refuse.
    #[tokio::test]
    async fn a_publication_that_no_read_could_open_is_refused_before_it_is_logged() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let empty = empty(&store);
        let catalog = empty.catalog().with_allocations_of(&registry()).unwrap().with_successors(Arc::new(Followed));
        let head = HeadState::from_parts(catalog, Arc::clone(&empty.meta), LiveIndex::new(None, TrieConfig::default()),
            rtdb_keys::memory::lineage_keys()).unwrap();
        for sized in [true, false] {
            let (output, mut descriptor) = file(1, 10);
            if !sized { descriptor.data.as_mut().unwrap().length = None; }
            let publication = Publication { table_oid: registry().entry(&docs()).unwrap().oid, base: rtdb_value::coord::Lsn(0), inputs: vec![],
                tail: Some((Version(0), Version(1))), outputs: vec![output], absorbs_erase: None, horizon: None };
            let event = CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap());
            let folded = head.step(Version(3), &event).unwrap();
            assert_eq!(folded.make_resident(&[docs()]).await.is_ok(), sized);
            assert_eq!(head.step_opening(Version(3), &event).is_ok(), sized);
        }
    }

    #[tokio::test]
    async fn ordered_catalog_apply_returns_the_replay_noop() {
        use rtdb_catalog::Decision;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, both) = flushed_head(&store);
        let before = both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap();
        let event = flush(docs(), 2, 10);
        let verdict = both.apply_catalog_event(Version(5), &event).await.unwrap();
        assert!(matches!(verdict, CatalogApplyOutcome::Unchanged(CatalogRefusal(crate::catalog::BoundedCatalogDecision::Table(Decision::AlreadyApplied)))));
        assert_eq!(both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap(), before);
        assert_eq!(both.catalog().at(), Version(4));
        assert_eq!(both.snapshot().trie_entries(&docs()).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn event_residency_preserves_the_cut_and_outlives_cache_eviction() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, both) = flushed_head(&store);
        let delta = both.catalog().with_head_image_with(&both.meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_value::coord::Lsn(4)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

        let cache = PageCache::funding_reads_from(MemoryBudget::new(1), MemoryBudget::new(1 << 22));
        let install = || HeadState::install(delta.root().unwrap(), &store, Arc::clone(&cache), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys());
        let head = install().await.unwrap();
        let head = head.captured_at(Version(7), Some(Default::default())).unwrap();
        let event = CatalogEvent::Removed { table_oid: head.catalog().table_catalog().entry(&docs()).unwrap().oid, names: Vec::new() };
        let resident = head.make_event_resident(&event).await.unwrap();
        assert_eq!(resident.applied_version(), Version(7));
        assert_eq!(resident.basis_head(), head.basis_head());
        assert!(resident.catalog().is_resident(&docs()));
        let next = resident.step(Version(8), &event).unwrap();
        drop(resident);
        assert!(!next.catalog().is_resident(&docs()));

        let publish = flush(docs(), 2, 10);
        let CatalogEvent::Publish(record) = &publish else { unreachable!() };
        let pin = head.make_event_resident(&publish).await.unwrap().catalog().publication_pages(record);
        assert!(head.catalog().is_resident(&docs()));
        assert!(!head.catalog().is_resident(&other()));
        let current = head.catalog().publication_resident(record, &pin).unwrap();
        let prepared = head.with_catalog(Arc::new(current));
        drop(pin);
        assert!(prepared.catalog().is_resident(&docs()));
        assert!(!prepared.catalog().is_resident(&other()));
        assert!(matches!(prepared.catalog().step(Version(8), &publish),
            Err(CatalogRefusal(crate::catalog::BoundedCatalogDecision::Table(rtdb_catalog::Decision::AlreadyApplied)))));
    }

    #[tokio::test]
    async fn an_installed_table_enters_the_scan_view_once_made_resident() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, both) = flushed_head(&store);
        let bare = both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_value::coord::Lsn(4)).unwrap();
        for (key, bytes) in bare.objects().unwrap() { put_unit(&store, &key, bytes).await; }
        assert!(HeadState::install(bare.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys()).await.is_err(),
            "an image without fold metadata cannot be resumed");
        let delta = both.catalog().with_head_image_with(&both.meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_value::coord::Lsn(4)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let install = || HeadState::install(delta.root().unwrap(), &store, Arc::clone(&cache), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys());
        let head = install().await.unwrap();
        assert_eq!(head.cut(), both.cut(), "the fold metadata is restored from the root");
        let limits = HeadLimits { tables: 3, ..HeadLimits::default() };
        assert_eq!(head.meta.limits(), HeadLimits::default(), "limits are not part of the image");
        assert_eq!(head.with_limits(limits).unwrap().meta.limits(), limits);
        assert!(head.snapshot().trie_entries(&docs()).unwrap().is_empty(), "an installed table's leaves are not read until a request needs them");
        let resident = head.make_resident(&[docs()]).await.unwrap();
        assert_eq!(resident.snapshot().trie_entries(&docs()).unwrap().len(), 1);
        assert!(resident.snapshot().trie_entries(&other()).unwrap().is_empty());
        let opened_again = install().await.unwrap();
        assert!(opened_again.snapshot().trie_entries(&docs()).unwrap().is_empty(), "a warm table cache does not make the attachment hold the leaves");
    }

    /// An object name under a producer's allocation, which a published object's store key requires.
    fn allocated(seq: u64) -> ObjectName {
        let mut database_id = [0x11; 32];
        database_id[..16].fill(0);
        database_id[22] = 0x41;
        database_id[24] = 0x81;
        ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes(database_id), seq }
    }

    /// The file `flush(docs(), 3, 10)` publishes.
    fn flushed_docs() -> ObjectName { allocated(10) }

    /// The head with `docs`' rows 1 to 3 flushed, and that head once an erase of row 2 is folded at 5.
    fn erased_head(store: &Arc<UnitStore>) -> (HeadState, HeadState) {
        erased_head_with(store, PageCache::new(MemoryBudget::new(1 << 22)))
    }

    fn erased_head_with(store: &Arc<UnitStore>, cache: Arc<PageCache>) -> (HeadState, HeadState) {
        let memory = MemoryBudget::new(1 << 24);
        let live = [1, 2, 3].iter().fold(LiveIndex::new(None, TrieConfig::default()), |live, id| put(&live, &docs(), *id, &memory)).seal();
        let empty = empty_with(store, cache);
        let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
        let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
        let flushed = head.step(Version(4), &flush(docs(), 3, 10)).unwrap();
        let (taints, _notice) = rtdb_catalog::Taint::erased(Version(5), Timestamp(5), vec![(docs(), event(&docs(), 2).iid, 0)]);
        let erased = flushed.step(Version(5), &taints[0]).unwrap();
        (flushed, erased)
    }

    /// The `Publish` of a rewrite of `docs`' flushed file that masks the erase at 5, whose one output holds the rows
    /// `ids`, with the output's sealed meta file stored under its key; and that key.
    async fn masked_rewrite(store: &Arc<UnitStore>, ids: &[i64]) -> (CatalogEvent, rtdb_blob::key::ObjectKey) {
        let events: Vec<_> = ids.iter().map(|id| event(&docs(), *id)).collect();
        let put = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64))]);
        let page = rtdb_format::batch::copy_event_batch_with_recency(&events, Some(put), None, false).unwrap();
        let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::lineage_keys().stats_seed()).sketching();
        metadata.write_leaf(&page).unwrap();
        let bytes = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap().0.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let (data, meta) = (allocated(20), allocated(21));
        let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(meta).unwrap()).unwrap();
        let length = bytes.len() as u64;
        let digest = put_unit(store, &key, bytes.into()).await.sha256;
        let output = ObjectRef { name: data, digest: [20; 32] };
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject { sealed: None, name: Some(data.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
            metadata: Some(publication::PhysicalObject { sealed: None, name: Some(meta.into()), sha256: Some(digest.to_vec()), length: Some(length), version: None }),
            trie_key: Some(TrieKey::l0(Version(20)).unwrap().to_string()),
            ..Default::default()
        };
        let publication = Publication { table_oid: registry().entry(&docs()).unwrap().oid, base: rtdb_value::coord::Lsn(4), inputs: vec![flushed_docs()], tail: None,
            outputs: vec![output], absorbs_erase: Some(Version(5)), horizon: None };
        (CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap()), key)
    }

    fn sketches(head: &HeadState) -> BTreeMap<String, Vec<u8>> {
        head.catalog().table_catalog().metadata(&docs()).unwrap().hlls.clone()
    }

    fn estimate(sketches: &BTreeMap<String, Vec<u8>>, column: &str) -> f64 {
        rtdb_format::hll::Hll::from_bytes(sketches[column].clone()).unwrap().estimate().round()
    }

    #[tokio::test]
    async fn a_masked_rewrite_restores_the_distinct_estimate_from_its_outputs_without_the_erased_values() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (flushed, erased) = erased_head(&store);
        assert_eq!(estimate(&sketches(&flushed), "_id"), 3.0);
        assert!(sketches(&erased).is_empty(), "the erase drops the sketches that may hold row 2");

        let (rewrite, key) = masked_rewrite(&store, &[1, 3]).await;
        assert_eq!(erased.step(Version(6), &rewrite).unwrap_err().code.name, "rtdb.index/head-step",
            "an erase-absorbing publication is folded only once its outputs' sketches are read");
        let rewritten = erased.make_event_resident(&rewrite).await.unwrap().step(Version(6), &rewrite).unwrap();
        let output = rtdb_format::metadata::MetadataFile::read(store.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec().into()).unwrap();
        assert_eq!(Some(sketches(&rewritten)), output.column_sketches().unwrap());
        assert_eq!(estimate(&sketches(&rewritten), "_id"), 2.0);
    }

    #[tokio::test]
    async fn replay_and_the_ordered_apply_fold_the_same_sketches_from_a_masked_rewrite() {
        let media = rtdb_unit_store::memory::MemoryUnits::new();
        let store = Arc::clone(media.writer());
        let (_, erased) = erased_head(&store);
        let (rewrite, key) = masked_rewrite(&store, &[1, 3]).await;
        let replayed = erased.make_event_resident(&rewrite).await.unwrap().step(Version(6), &rewrite).unwrap();
        let CatalogApplyOutcome::Applied(applied) = erased.apply_catalog_event(Version(6), &rewrite).await.unwrap() else {
            panic!("the rewrite absorbs the erase it witnesses");
        };
        assert!(!sketches(&applied).is_empty());
        assert_eq!(sketches(&replayed), sketches(&applied));
        assert_eq!(replayed.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap(),
            applied.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_value::coord::Lsn(0)).unwrap());

        media.retire(&key).await.unwrap();
        replayed.make_event_resident(&rewrite).await
            .expect("a rewrite the catalog already records is not read again, as its outputs may since be collected");
    }

    #[tokio::test]
    async fn a_cache_sized_at_nothing_funds_an_outputs_sketch_read_from_the_writers_budget_and_refuses_cleanly_without_it() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (rewrite, _) = masked_rewrite(&store, &[1, 3]).await;
        let (_, funded) = erased_head_with(&store, PageCache::funding_reads_from(MemoryBudget::new(0), MemoryBudget::new(1 << 24)));
        let rewritten = funded.make_event_resident(&rewrite).await.unwrap().step(Version(6), &rewrite).unwrap();
        assert_eq!(estimate(&sketches(&rewritten), "_id"), 2.0);

        let (_, unfunded) = erased_head_with(&store, PageCache::new(MemoryBudget::new(0)));
        let refused = unfunded.make_event_resident(&rewrite).await.unwrap_err();
        assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)), "a retryable refusal, not a fold without the sketches");
        let refused = unfunded.apply_catalog_event(Version(6), &rewrite).await.unwrap_err();
        assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
    }

    #[test]
    fn planning_reads_no_sketch_of_a_table_another_lineage_database_erased_from() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (flushed, _) = erased_head(&store);
        let subjects = rtdb_fold_core::erasure::ErasedSubjects {
            t_e: Timestamp(5), version: 0, tables: BTreeMap::from([(docs(), BTreeMap::from([(event(&docs(), 2).iid, u64::MAX)]))]), versions: BTreeMap::new(),
        };
        let mut ledger = rtdb_fold_core::erasure::LineageErasures::default();
        ledger.add(&subjects);

        let mut own = rtdb_fold_core::erasure::LineageErasures::default();
        own.extend(&ledger);
        assert!(flushed.with_lineage_erasures(Arc::new(own)).snapshot().column_sketches(&docs()).is_some(),
            "the database's own erase drops its sketches through its log");
        let mut inherited = rtdb_fold_core::erasure::LineageErasures::default();
        inherited.extend_inherited(&ledger);
        let descendant = flushed.with_lineage_erasures(Arc::new(inherited));
        assert_eq!(descendant.snapshot().column_sketches(&docs()), None);

        let oid = descendant.catalog().table_catalog().entry(&docs()).unwrap().oid;
        let drop = CatalogEvent::DropSketches(vec![rtdb_format::catalog::entry::DroppedSketches { oid, through: 5 }]);
        let dropped = descendant.step(Version(1_000), &drop).unwrap();
        let meta = dropped.catalog().table_catalog().metadata(&docs()).cloned().unwrap();
        assert_eq!(meta.sketches_dropped, Some(rtdb_catalog::SketchDrop { at: Version(1_000), through: Timestamp(5) }));
        assert_eq!(dropped.snapshot().column_sketches(&docs()).map(BTreeMap::len), Some(0),
            "planning reads the table's sketches again once its log drops them for the erase");
    }
}
