use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::trie::TrieConfig;
use rtdb_typed::bound;
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, coord::Version, coord::Cut as Basis, position::{TransactionKey, TxId}},
    rtdb_keys::lineage::LineageKeys,
    rtdb_value::object::ObjectRef, rtdb_value::coord::SpaceId,
};

use crate::catalog::{CatalogTrie, TrieCatalog};
use crate::snapshot::Snapshot;
use crate::catalog::{BoundedCatalog, CatalogEvent, CatalogRefusal, PageCache, TableTries};
use crate::live::LiveIndex;
use crate::catalog::TableCatalog;
use rtdb_value::coord::TimedCut as Cut;
use crate::{history::DbHead, meta::HeadLimits};
use crate::history::RestoreRecord;

mod row_lookup;
mod sketches;

pub use row_lookup::{CapturedMask, ErasedRow, RowLookup, StoredKeptGroups};

use sketches::PublishedSketches;

/// Everything a writer decides against at its head: the installed rows, which are the live index over the current
/// catalog and the catalog itself, beside the bounded non-row metadata at the same cut.
///
/// The snapshot's file view holds only the tables whose catalog leaves are resident: a read or decision first calls
/// [`HeadState::make_resident`] for the tables it touches, so writer memory stays bounded by the page cache.
#[derive(Clone, Debug)]
pub struct HeadState {
    rows: Arc<IndexRows>,
    pub meta: Arc<DbHead>,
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
    pub fn new(snapshot: Snapshot, catalog: Arc<BoundedCatalog>) -> Self { Self { snapshot, catalog } }

    /// The live index over the resident files of [`IndexRows::catalog`].
    pub fn snapshot(&self) -> &Snapshot { &self.snapshot }

    /// The folded catalog whose resident leaves [`IndexRows::snapshot`] reads.
    pub fn catalog(&self) -> &Arc<BoundedCatalog> { &self.catalog }

    pub fn into_snapshot(self) -> Snapshot { self.snapshot }
}

#[derive(Debug)]
pub enum CatalogApplyOutcome {
    Applied(HeadState),
    Unchanged(CatalogRefusal),
}

impl HeadState {
    /// The head reading `snapshot` over `catalog` under `meta`.
    pub fn new(snapshot: Snapshot, catalog: Arc<BoundedCatalog>, meta: Arc<DbHead>) -> Self {
        Self { rows: Arc::new(IndexRows::new(snapshot.with_erase_history(&meta), catalog)), meta }
    }

    /// The live index over the resident files of the catalog this head reads.
    pub fn snapshot(&self) -> &Snapshot { self.rows.snapshot() }

    /// The snapshot this head reads, without the catalog and metadata.
    pub fn into_snapshot(self) -> Snapshot { Arc::unwrap_or_clone(self.rows).into_snapshot() }

    /// The folded catalog whose resident leaves this head's snapshot reads.
    pub fn catalog(&self) -> &Arc<BoundedCatalog> { self.rows.catalog() }

    /// This head reading `snapshot` instead, over the same catalog and metadata.
    pub fn with_snapshot(self, snapshot: Snapshot) -> Self {
        Self::new(snapshot, Arc::clone(self.catalog()), self.meta)
    }

    /// This head over `catalog`, compacting eligible metadata when its retained floor advances.
    pub fn with_catalog(self, catalog: Arc<BoundedCatalog>) -> Self {
        let floor = catalog.fold().read_floor();
        let meta = if floor > self.catalog().fold().read_floor() {
            Arc::new(self.meta.compact_expiry_carries(floor))
        } else {
            Arc::clone(&self.meta)
        };
        Self::new(self.snapshot().clone(), catalog, meta)
    }

    /// This head under `meta` instead, reading the same snapshot over the same catalog.
    pub fn with_meta(self, meta: Arc<DbHead>) -> Self { Self::new(self.snapshot().clone(), Arc::clone(self.catalog()), meta) }

    /// The head of a database no flush has published yet: a catalog named under `database id` and an empty live index.
    /// Its registry holds the batch-time table alone, which a flush publishes though no transaction writes it.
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
        let mut view = TrieCatalog::default().with_cataloged_retirements(catalog.retired_tables());
        for table in catalog.tables() {
            if catalog.retirement(table).is_some() { continue; }
            if let Some(tries) = catalog.resident_tries(table) {
                view = view.with_live_tries(table.clone(), scan_tries(&tries, &meta)?, meta.head().system_time)?;
            }
        }
        let snapshot = Snapshot::new(Arc::new(view), Arc::clone(catalog.table_catalog()), Arc::new(live), lineage_keys);
        Ok(Self::new(snapshot, Arc::new(catalog), meta))
    }

    /// The state of another shard of this head's database at its root `root`, as the root of roots lists it (SHARD-v1
    /// §8): its catalog installed through this head's store, page cache and lineage keys, the head its image records,
    /// and an empty live index whose flushed position is the root's version frontier. The shard's stream
    /// suffix above the root continues it.
    pub async fn shard_root_head(&self, root: &crate::catalog::ShardRoot) -> Result<Self> {
        let catalog = self.catalog().install_listed(root.root).await?;
        let meta = catalog.head_image()?
            .ok_or_else(|| Anomaly::from_code(crate::errors::HEAD_INSTALL, "A shard's root records no head"))?;
        let tx_id = i64::try_from(root.frontier.0).map(TxId)
            .map_err(|_| Anomaly::from_code(crate::errors::HEAD_INSTALL, "A shard root's frontier exceeds the transaction id range"))?;
        let flushed = TransactionKey { tx_id, system_time: meta.head().system_time };
        Self::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(flushed), TrieConfig::default()), self.snapshot().lineage_keys().clone())
    }

    /// This head's flushed image: its catalog, the files and fold metadata its newest root names, with an empty live index
    /// whose flushed position is the catalog's frontier, as [`Self::shard_root_head`] reads a shard's listed root. `None`
    /// where the catalog records no head image yet, which is a shard that never flushed.
    pub fn flushed_image(&self) -> Result<Option<Self>> {
        let catalog = self.catalog().as_ref().clone();
        let Some(meta) = catalog.head_image()? else { return Ok(None) };
        let tx_id = i64::try_from(catalog.frontier().0).map(TxId)
            .map_err(|_| Anomaly::from_code(crate::errors::HEAD_INSTALL, "A flushed image's frontier exceeds the transaction id range"))?;
        let flushed = TransactionKey { tx_id, system_time: meta.head().system_time };
        Self::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(flushed), TrieConfig::default()), self.snapshot().lineage_keys().clone()).map(Some)
    }

    /// The head of a published image: the catalog installed from `root`, the head its register snapshots record, and `live`.
    pub async fn install(root: ObjectRef, store: &Arc<UnitStore>, cache: Arc<PageCache>, live: LiveIndex, lineage_keys: LineageKeys) -> Result<Self> {
        Self::install_with(root, store, cache, live, lineage_keys, BoundedCatalog::head_image).await
    }

    pub(crate) async fn install_with(
        root: ObjectRef, store: &Arc<UnitStore>, cache: Arc<PageCache>, live: LiveIndex, lineage_keys: LineageKeys,
        open_head: impl FnOnce(&BoundedCatalog) -> Result<Option<DbHead>>,
    ) -> Result<Self> {
        let catalog = BoundedCatalog::install(root, store.clone(), lineage_keys.object_names().clone(), cache).await?;
        let meta = open_head(&catalog)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::HEAD_INSTALL, "The catalog root records no head"))?;
        let view = TrieCatalog::default().with_cataloged_retirements(catalog.retired_tables());
        let snapshot = Snapshot::new(Arc::new(view), Arc::clone(catalog.table_catalog()), Arc::new(live), lineage_keys);
        Ok(Self::new(snapshot, Arc::new(catalog), Arc::new(meta)))
    }

    /// This head with its live index sealed, so the rows applied so far can be frozen for a flush cut while later
    /// applies go to a new segment.
    pub fn seal_live(&self) -> Self {
        let live = Arc::new(self.live().seal());
        let snapshot = Snapshot::new(Arc::clone(self.snapshot().trie_catalog_ref()), Arc::clone(self.snapshot().shared_table_catalog()), live, self.snapshot().lineage_keys().clone())
            .with_lineage_erasures(Arc::clone(self.snapshot().lineage_erasures()));
        self.clone().with_snapshot(snapshot)
    }

    /// This head with `placements`, the placement classes a global record of home's stream declared, in its table
    /// catalog ([`Snapshot::with_declared_placements`]); its cut is unchanged (SHARD-v1 V6, §7).
    pub fn with_declared_placements(
        &self, placements: &std::collections::BTreeMap<rtdb_value::id::TableRef, rtdb_value::id::PlacementClass>,
    ) -> rtdb_value::error::Result<Self> {
        Ok(self.clone().with_snapshot(self.snapshot().with_declared_placements(placements)?))
    }

    /// This head with side-index declaration changes folded into its table catalog; its cut is unchanged.
    pub fn with_declared_index_changes(
        &self,
        changes: &std::collections::BTreeMap<(rtdb_value::id::TableRef, String), Option<rtdb_format::derived::IndexDeclaration>>,
    ) -> rtdb_value::error::Result<Self> {
        Ok(self.clone().with_snapshot(self.snapshot().with_index_changes(changes)?))
    }

    /// This head reading under `erased`, the erases of its lineage chain as of the caller's latest ledger read.
    pub fn with_lineage_erasures(&self, erased: Arc<rtdb_fold_core::erasure::LineageErasures>) -> Self {
        self.clone().with_snapshot(self.snapshot().clone().with_lineage_erasures(erased))
    }

    /// This head, whose reads ask `reader` once for what a missing key's explanation may have missed past `ledgers`.
    pub fn with_erasure_reader(
        &self,
        reader: Arc<crate::ledger::erase_ledger::ErasureReader>,
        ledgers: rtdb_fold_core::erasure::LedgerMark,
        limit: u64,
    ) -> Self {
        self.clone().with_snapshot(self.snapshot().clone().with_erasure_reader(reader, ledgers, limit))
    }

    /// This head reading its files through `successors` for the reading database.
    pub fn following(&self, successors: Arc<dyn crate::catalog::Successors>) -> Self {
        self.clone().with_catalog(Arc::new(self.catalog().with_successors(successors)))
    }

    /// This head following the successors `previous` follows, where its own catalog, rebuilt from an image, follows
    /// none: a head that replaces a reader's keeps that reader's view of what an erase replaced.
    pub fn keeping_successors_of(self, previous: &HeadState) -> Self {
        if !self.catalog().successors().none_apply() { return self; }
        self.following(Arc::clone(previous.catalog().successors()))
    }

    /// This head taking from `root`, which the `RootPublish` it is about to fold names, each sketch page it does not hold
    /// as stored: see [`BoundedCatalog::with_adopted_sketches`].
    pub async fn with_adopted_sketches(&self, root: rtdb_value::object::ObjectRef) -> Result<Self> {
        if !self.catalog().adopts_sketches() { return Ok(self.clone()); }
        Ok(self.with_statistics_of(self.catalog().with_adopted_sketches(root).await?))
    }

    pub async fn localize_fork_pages(&self) -> Result<Self> {
        Ok(self.clone().with_catalog(Arc::new(self.catalog().localize_fork_pages().await?)))
    }

    /// This head with the sketches of each table whose page it cannot encode cleared: what a root cut with no record
    /// appended holds, since no `SketchesDropped` can precede it.
    pub fn without_pending_sketches(&self) -> Self {
        if !self.catalog().sketches_pending() { return self.clone(); }
        self.with_statistics_of(self.catalog().without_pending_sketches())
    }

    /// This head over `catalog`, which differs from its own only in the statistics planning reads.
    fn with_statistics_of(&self, catalog: BoundedCatalog) -> Self {
        let snapshot = Snapshot::new(Arc::clone(self.snapshot().trie_catalog_ref()), Arc::clone(catalog.table_catalog()),
            Arc::clone(self.snapshot().live_ref()), self.snapshot().lineage_keys().clone())
            .with_lineage_erasures(Arc::clone(self.snapshot().lineage_erasures()));
        Self::new(snapshot, Arc::new(catalog), Arc::clone(&self.meta))
    }

    /// This head with `limits` on its fold metadata's maps: they are not part of the image, so an installed head starts
    /// with the defaults.
    pub fn with_limits(&self, limits: HeadLimits) -> Self {
        self.clone().with_meta(Arc::new(self.meta.as_ref().clone().with_limits(limits)))
    }

    /// The catalog image a flush writes and publishes: the folded catalog recording this head's register snapshots.
    pub fn image(&self) -> Result<BoundedCatalog> { self.catalog().with_head_image(self.meta.as_ref()) }

    pub fn cut(&self) -> Cut { self.meta.head() }

    pub fn check_not_undone(&self, position: u64) -> Result<()> { self.meta.check_not_undone(position) }

    pub fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64 {
        self.meta.surviving_position_at(position, time)
    }

    pub fn live(&self) -> &LiveIndex { self.snapshot().live() }

    /// Loads the leaves of `tables` through the page cache and puts their files in the snapshot's view.
    /// The view keeps the other tables only while their leaves stay resident, so it never outgrows the cache.
    /// Those of `tables` whose files the catalog holds and this head's view does not read yet.
    pub fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef> {
        tables.into_iter()
            .filter(|table| self.catalog().flushed(table).is_some() && self.catalog().retirement(table).is_none()
                && !self.snapshot().trie_catalog().holds(table))
            .cloned().collect()
    }

    pub async fn make_resident(&self, tables: &[TableRef]) -> Result<HeadState> {
        let mut loaded = Vec::with_capacity(tables.len());
        for table in tables {
            if self.catalog().retirement(table).is_none() {
                loaded.push(self.catalog().tries(table).await?);
            }
        }
        let requested: BTreeSet<&TableRef> = tables.iter().collect();
        let mut view = self.snapshot().trie_catalog().retaining(|table| {
            requested.contains(&table) || self.catalog().is_resident(table) || self.catalog().retirement(table).is_some()
        });
        for tries in &loaded {
            view = view.with_live_tries(tries.table().clone(), scan_tries(tries, &self.meta)?, self.cut().system_time)?;
        }
        let snapshot = self.snapshot().clone().with_trie_catalog(Arc::new(view));
        Ok(Self::new(snapshot, Arc::clone(self.catalog()), Arc::clone(&self.meta)))
    }

    /// This head with what [`HeadState::step`] reads to fold `event` resident: the leaves of its
    /// [`HeadState::touched_tables`], and the column sketches of an erase-absorbing publication's outputs.
    pub async fn make_event_resident(&self, event: &CatalogEvent) -> Result<HeadState> {
        let resident = self.make_resident(&self.touched_tables(event)).await?;
        let catalog = resident.catalog().with_absorbed_sketches(event, &PublishedSketches).await?;
        Ok(resident.with_catalog(Arc::new(catalog)))
    }

    /// This head restored in place by `restore`: the fold rolled back, every file admitted before its record read
    /// under its cap, and the catalog advanced to the record, so a job planned on the next root is not taken for one
    /// planned before the restore. The head's live index must be empty, every row flushed into the files the cap reaches.
    pub fn restored(&self, restore: RestoreRecord) -> Result<Self> {
        if self.live().row_count() != 0 {
            return Err(Anomaly::from_code(crate::errors::RESTORE_UNFLUSHED, "A restore folds only over a head with every row flushed"));
        }
        let catalog = Arc::new(self.catalog().step(Version(restore.at), &CatalogEvent::Advance)
            .map_err(|CatalogRefusal(decision)| Anomaly::from_code(crate::errors::RESTORE_CATALOG,
                format!("The catalog refused to advance to a restore: {decision:?}")))?);
        let meta = Arc::new(self.meta.restored(restore)?);
        let mut view = TrieCatalog::default().with_cataloged_retirements(self.catalog().retired_tables());
        for table in self.catalog().tables() {
            if self.catalog().retirement(table).is_some() { continue; }
            if let Some(tries) = self.catalog().resident_tries(table) {
                view = view.with_live_tries(table.clone(), scan_tries(&tries, &meta)?, meta.head().system_time)?;
            }
        }
        let snapshot = self.snapshot().clone().with_trie_catalog(Arc::new(view));
        Ok(Self::new(snapshot, catalog, meta))
    }

    /// This shard's head after home's global `restore` (SHARD-v1 §8 "Restore", V6), which every shard applies before any
    /// later version. The record's batch may be another stream's, so the shard restores to its own last batch at or
    /// below it. A shard that wrote after the cap is restored in place as [`HeadState::restored`] restores a database,
    /// its live index flushed first. One whose head is at or below the cap has no row or file to undo, and keeps them;
    /// its global replica, the definitions and custody groups it took from home's global records, still goes back to
    /// the cap, as home's does, to home's cut: the replica is stamped at home's versions ([`DbHead::restored_global_replica`]).
    pub fn restored_shard(&self, restore: RestoreRecord) -> Result<Self> {
        let cut = self.cut();
        if cut.basis.position() <= restore.position {
            let meta = Arc::new(self.meta.restored_global_replica(restore)?);
            return Ok(self.clone().with_meta(meta));
        }
        let position = restore.position.min(cut.basis.position());
        self.restored(RestoreRecord { position, ..restore })
    }

    /// Installs the cover recorded on a restore after the owner has been rewound to the selected cut.
    pub fn with_restored_edep_cover(self, marker: Version, sections: &rtdb_history::Entry) -> Result<Self> {
        let cover = sections.decode_section::<crate::history::edep_cover::EdepCoverSection>()?;
        let meta = self.meta.with_edep_cover_at(marker, cover.as_ref().map(|section| &section.0))?;
        Ok(self.with_meta(Arc::new(meta)))
    }

    pub fn with_census(mut self, census: crate::census::CensusFold) -> Self {
        self.meta = Arc::new(self.meta.as_ref().clone().with_census_fold(census));
        self
    }

    pub fn with_edited_census(mut self, at: u64, census: crate::census::CensusFold) -> Self {
        let floor = self.catalog().fold().read_floor();
        self.meta = Arc::new(self.meta.as_ref().clone().with_edited_census(at, floor, census));
        self
    }

    /// The census of the rows whose cell `keep` holds (SHARD-v2 R57 §1): a row is kept or dropped by the cell its iid
    /// starts with, `Cell::Home` for a row of a table no placement places.
    pub fn census_for_places(&self, keep: impl Fn(rtdb_value::cell::Cell) -> bool) -> Result<Self> {
        use rtdb_value::cell::Cell;

        let placed = self.snapshot().table_catalog().entries()
            .filter(|entry| !self.snapshot().placement(&entry.table).is_home())
            .map(|entry| crate::census::table_id(self.snapshot().lineage_keys(), &entry.table))
            .collect::<BTreeSet<_>>();
        let mut meta = self.meta.as_ref().clone();
        meta.census_fold_mut().retain(|(table, iid)| {
            let cell = if placed.contains(&table) { Cell::At(iid.cell()) } else { Cell::Home };
            keep(cell)
        })?;
        Ok(self.clone().with_meta(Arc::new(meta)))
    }

    pub fn census_for_shard(&self, shard: rtdb_format::log_record::shard::ShardId) -> Result<Self> {
        let placement = self.meta.shard_placement();
        self.census_for_places(|cell| placement.owner(cell).shard == shard)
    }

    pub fn census_for_split_receiver(&self, keep: impl Fn(rtdb_value::cell::Cell) -> bool) -> Result<Self> {
        Ok(self.census_for_places(keep)?.with_zero_census_moments())
    }

    /// The receiver of a split takes the giver's data cells and starts its own blocks of escrow (R87 §2.7.3).
    pub fn without_giver_blocks_for_split(&self) -> Self {
        let table = bound::bound_blocks_table().table.table_ref();
        let catalog = self.catalog().without_split_table(&table);
        let snapshot = self.snapshot().without_split_table(&table);
        Self::new(snapshot, Arc::new(catalog), Arc::clone(&self.meta))
    }

    /// The census of a birth's child (SHARD-v2 R60 P1 §4, "Other head-meta at birth"): each of `listings`, home's image's head
    /// and every `P*` owner's root's head at the birth's one `u`, gives the census of the rows of its share, those whose cell
    /// its `keep` holds ([`Self::census_for_split_receiver`], `Cell::Home` being home's), and the child's is their sum
    /// ([`crate::census::CensusFold::readmit`]). Shares are disjoint, so no row is counted twice. Moments start at zero: the
    /// child starts its own at its birth time when it opens.
    pub fn birth_census(listings: &[(&HeadState, &dyn Fn(rtdb_value::cell::Cell) -> bool)]) -> Result<crate::census::CensusFold> {
        let mut census: Option<crate::census::CensusFold> = None;
        for (head, keep) in listings {
            let share = head.census_for_split_receiver(*keep)?.meta.census_fold().clone();
            match &mut census {
                Some(census) => census.readmit(&share)?,
                None => census = Some(share),
            }
        }
        census.ok_or_else(|| Anomaly::from_code(crate::errors::BIRTH_COMPOSE, "A birth composes at least home's image"))
    }

    pub fn with_zero_census_moments(&self) -> Self {
        let mut meta = self.meta.as_ref().clone();
        meta.census_fold_mut().zero_moments();
        self.clone().with_meta(Arc::new(meta))
    }

    pub async fn read_census_snapshot(&self, digest: rtdb_value::hash::Digest) -> Result<crate::census::CensusFold> {
        let database = uuid::Uuid::from_bytes(self.cut().basis.database_id());
        self.catalog().read_census_snapshot(database, digest).await
    }

    pub async fn load_restore_census(
        &self, restore: &RestoreRecord, persisted: &[crate::sections::PersistedCensus],
        shard: Option<rtdb_format::log_record::shard::ShardId>,
    ) -> Result<crate::census::CensusFold> {
        let own = shard.unwrap_or(rtdb_format::log_record::shard::ShardId::HOME);
        let entry = persisted.iter().find(|entry| entry.shard == own)
            .ok_or_else(|| Anomaly::from_code(crate::errors::MISSING_SNAPSHOT, "The restore record carries no persisted census for this shard"))?;
        let census = self.read_census_snapshot(entry.digest).await?;
        if census.aggregate().register() != self.meta.census_register() || census.time() != restore.cap {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted restore census disagrees with the restored cut or register"));
        }
        Ok(census)
    }

    pub async fn load_edited_census(
        &self, previous: u32, declaration: &rtdb_format::census::CensusRegister,
        persisted: &[crate::sections::PersistedCensus],
        shard: Option<rtdb_format::log_record::shard::ShardId>,
    ) -> Result<crate::census::CensusFold> {
        if self.meta.census_register().version() != previous || declaration.version() <= previous {
            return Err(Anomaly::from_code(crate::errors::REGISTER_VERSION, "A census edit must advance the active register version"));
        }
        let own = shard.unwrap_or(rtdb_format::log_record::shard::ShardId::HOME);
        let entry = persisted.iter().find(|entry| entry.shard == own)
            .ok_or_else(|| Anomaly::from_code(crate::errors::MISSING_SNAPSHOT, "The census register edit carries no persisted census for this shard"))?;
        let census = self.read_census_snapshot(entry.digest).await?;
        if census.aggregate().register() != declaration || census.time() != self.meta.census_fold().time() {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The persisted register census disagrees with the cut or declaration"));
        }
        Ok(census)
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

    pub(crate) fn deadline_row_ids(
        &self, row: &rtdb_history::row_deadline::RowAddress,
    ) -> Result<(rtdb_value::id::Iid, rtdb_value::id::Iid)> {
        let keys = self.snapshot().lineage_keys();
        let id = rtdb_value::id::EntityId::Binary(row.row_key.clone());
        let iid = crate::live::row_iid(keys, &row.table, self.snapshot().placement(&row.table), &id, None)?;
        let table = crate::census::table_id(keys, &row.table);
        Ok((table, iid))
    }

    pub async fn load_lineage_mask_census(
        &self, persisted: &[crate::sections::PersistedCensus], shard: rtdb_format::log_record::shard::ShardId,
    ) -> Result<crate::census::CensusFold> {
        let entry = persisted.iter().find(|entry| entry.shard == shard)
            .ok_or_else(|| Anomaly::from_code(crate::errors::MISSING_SNAPSHOT, "The lineage mask carries no persisted census for this shard"))?;
        let census = self.read_census_snapshot(entry.digest).await?;
        let before = self.meta.census_fold();
        if census.aggregate().register() != before.aggregate().register() || census.time() != before.time()
            || census.moment_time() < before.moment_time()
        {
            return Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "The lineage mask census disagrees with the cut or register"));
        }
        Ok(census)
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
        census.restore_moments(before, at.max(before.moment_time()))?;
        Ok(census)
    }

    pub async fn rebuild_census_register(
        &self, previous: u32, declaration: rtdb_format::census::CensusRegister, at: Timestamp,
        buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
        shard: Option<rtdb_format::log_record::shard::ShardId>,
    ) -> Result<crate::census::CensusFold> {
        if self.meta.census_register().version() != previous || declaration.version() <= previous {
            return Err(Anomaly::from_code(crate::errors::REGISTER_VERSION, "A census edit must advance the active register version"));
        }
        let cut = Cut { system_time: self.meta.census_fold().time(), ..self.cut() };
        let census = crate::persisted::rebuild_census(self, buffers, memory, cut, declaration).await?;
        let mut census = match shard {
            None => census,
            Some(shard) => self.clone().with_census(census).census_for_shard(shard)?.meta.census_fold().clone(),
        };
        census.start_moments(at.max(self.meta.census_fold().moment_time()));
        Ok(census)
    }

    /// This head after a merge's composition at its `Adopted` (SHARD-v2 R60 P1 §3), at `at`, the `Adopted`'s version, of the
    /// merge whose `Place` at `place` this catalog holds pending, out of `giver`: the head of the giver's root the
    /// `Adopted` names ([`HeadState::shard_root_head`]). The catalog composes every table of either ([`BoundedCatalog::compose_merge`])
    /// and the census takes the giver's. A merge composed already, as a root's image may hold it, changes nothing, census
    /// included, so the writer and every replay fold an `Adopted` alike and once. The giver's tail above its root comes over
    /// as the `Adopted`'s frames.
    pub async fn composed(&self, place: Version, at: Version, giver: &HeadState) -> Result<Self> {
        if self.catalog().merge_composed(place) {
            return Ok(self.clone());
        }
        let mut census = self.meta.census_fold().clone();
        census.readmit(giver.meta.census_fold())?;
        self.composed_with_census(place, at, giver, census).await
    }

    /// [`HeadState::composed`] with the merged census `census`: the writer's, which joins the giver's into the census it held
    /// before the tail.
    pub async fn composed_with_census(&self, place: Version, at: Version, giver: &HeadState, census: crate::census::CensusFold) -> Result<Self> {
        if self.catalog().merge_composed(place) {
            return Ok(self.clone());
        }
        let given_tables: Vec<TableRef> = giver.catalog().tables()
            .filter(|table| giver.catalog().retirement(table).is_none()).cloned().collect();
        let tables: Vec<TableRef> = self.catalog().tables().cloned().chain(given_tables.iter().cloned())
            .collect::<BTreeSet<_>>().into_iter().collect();
        let own = self.make_resident(&tables).await?;
        let given = giver.make_resident(&given_tables).await?;
        let mut catalog = own.with_staged_allocations()?;
        let mut snapshot = own.snapshot().clone();
        let missing: Vec<TableRef> = given_tables.iter()
            .filter(|table| catalog.table_catalog().entry(table).is_none())
            .cloned().collect();
        if !missing.is_empty() {
            let schema = Arc::new(snapshot.table_catalog().with_entries_for(missing)?);
            snapshot = snapshot.with_table_catalog(Arc::clone(&schema));
            catalog = catalog.with_allocations_of(&schema)?;
        }
        let catalog = catalog.compose_merge(at, place, given.catalog()).map_err(|CatalogRefusal(decision)| Anomaly::from_code(
            crate::errors::MERGE_COMPOSE,
            format!("The catalog cannot compose the merge whose Place is at version {}: {decision:?}", place.0),
        ))?;
        let mut view = TrieCatalog::default().with_cataloged_retirements(catalog.retired_tables());
        for table in catalog.tables() {
            if catalog.retirement(table).is_some() { continue; }
            if let Some(tries) = catalog.resident_tries(table) {
                view = view.with_live_tries(table.clone(), scan_tries(&tries, &own.meta)?, own.meta.head().system_time)?;
            }
        }
        let snapshot = snapshot.with_trie_catalog(Arc::new(view));
        let moved = own.catalog().pending_merges().get(&place).ok_or_else(|| Anomaly::from_code(
            crate::errors::MERGE_COMPOSE, "A composition requires the moved cells of its pending Place",
        ))?;
        let meta = own.meta.with_merged_row_addresses(&given.meta, moved, place)?
            .inherit_owner_counters(&given.meta, place)?.with_census_fold(census);
        Ok(Self::new(snapshot, Arc::new(catalog), Arc::new(meta)))
    }

    /// Opens exactly the flushed giver image the closing Place bound, independently of newer published roots.
    pub async fn flushed_giver_head(&self, giver: &rtdb_format::log_record::shard::FlushedGiver) -> Result<Self> {
        let root = crate::catalog::ShardRoot {
            shard: giver.shard, places: giver.places.clone(), root: giver.root, frontier: giver.frontier, through: giver.through,
        };
        let head = self.shard_root_head(&root).await?;
        if (giver.shard != rtdb_format::log_record::shard::ShardId::HOME && head.catalog().frontier() != giver.frontier)
            || crate::catalog::root_name(head.catalog().database_id(), giver.through) != giver.root.name
        {
            return Err(Anomaly::from_code(crate::errors::MERGE_COMPOSE, "A flushed giver root must match its catalog coordinates"));
        }
        Ok(head)
    }

    /// Replays one by-reference Adopted into the owner that received the Place.
    pub async fn adopt_flushed_roots(
        &self, place: Version, at: Version, owner: rtdb_format::log_record::shard::ShardId,
        givers: &[rtdb_format::log_record::shard::FlushedGiver],
    ) -> Result<Self> {
        use rtdb_format::log_record::shard::{ShardId, ShardRecord};
        use rtdb_value::cell::CellMask;

        if at <= place {
            return Err(Anomaly::from_code(crate::errors::MERGE_COMPOSE, "An Adopted must follow its flushed Place"));
        }
        if self.catalog().merge_composed(place) { return Ok(self.clone()); }
        self.meta.shard_placement().require_flushed_place(place, owner, givers)?;
        let mut opened = Vec::with_capacity(givers.len());
        for giver in givers {
            let cells = CellMask::of(giver.places.iter().filter_map(|range| crate::history::PlacedRange::from(range).cells()));
            opened.push((self.flushed_giver_head(giver).await?, cells));
        }
        let shares: Vec<_> = opened.iter().map(|(head, cells)| (head, cells.clone())).collect();
        let mut composed = self.composed_flushed_handoff(place, at, &shares).await?;
        let mut inherited = composed.meta.with_flushed_edep_cover(
            place, opened.iter().map(|(giver, _)| giver.meta.index().as_ref()),
        )?;
        for (giver, (head, _)) in givers.iter().zip(&opened) {
            if giver.shard != ShardId::HOME && inherited.shard_placement().ranges_of(giver.shard).is_empty() {
                inherited = inherited.inherit_owner_counters(&head.meta, place)?;
            }
        }
        composed.meta = Arc::new(inherited);
        if owner != ShardId::HOME {
            let mut moved = CellMask::default();
            let tenancies: Vec<_> = opened.iter().map(|(giver, cells)| {
                moved = moved.union(cells);
                (giver.meta.as_ref(), cells.clone())
            }).collect();
            let carried = composed.meta.with_flushed_tenancy_shares(place, &moved, &tenancies)?;
            return Ok(composed.with_meta(Arc::new(carried)));
        }
        let meta = composed.meta.fold_shard_record(&ShardRecord::AdoptedRoots { place: place.0, givers: givers.to_vec() }, at.0)?;
        Ok(composed.with_meta(Arc::new(meta)))
    }

    /// Adopts all the flushed shares of one Place, at the version of its one Adopted.
    pub async fn composed_flushed_handoff(
        &self, place: Version, at: Version, givers: &[(&HeadState, rtdb_value::cell::CellMask)],
    ) -> Result<Self> {
        use rtdb_value::cell::{Cell, CellMask};

        if self.catalog().merge_composed(place) { return Ok(self.clone()); }
        let refuse = |message| Anomaly::from_code(crate::errors::MERGE_COMPOSE, message);
        let mut moved = CellMask::default();
        for (_, cells) in givers {
            if cells.is_empty() || !moved.intersect(cells).is_empty() {
                return Err(refuse("The Adopted giver shares must be nonempty and disjoint"));
            }
            moved = moved.union(cells);
        }
        if self.catalog().pending_merges().get(&place) != Some(&moved) {
            return Err(refuse("The Adopted giver shares must tile the pending Place"));
        }

        let tables: Vec<_> = self.catalog().tables()
            .chain(givers.iter().flat_map(|(giver, _)| giver.catalog().tables()))
            .cloned().collect::<BTreeSet<_>>().into_iter().collect();
        let own = self.make_resident(&tables).await?;
        let mut catalog = own.with_staged_allocations()?;
        let mut snapshot = own.snapshot().clone();
        let missing: Vec<_> = tables.into_iter().filter(|table| catalog.table_catalog().entry(table).is_none()).collect();
        if !missing.is_empty() {
            let schema = Arc::new(snapshot.table_catalog().with_entries_for(missing)?);
            snapshot = snapshot.with_table_catalog(Arc::clone(&schema));
            catalog = catalog.with_allocations_of(&schema)?;
        }

        let mut meta = own.meta.as_ref().clone();
        let mut census = meta.census_fold().clone();
        let mut resident = Vec::with_capacity(givers.len());
        for (giver, cells) in givers {
            let tables: Vec<_> = giver.catalog().tables().cloned().collect();
            let giver = giver.make_resident(&tables).await?;
            let share = giver.census_for_split_receiver(|cell| matches!(cell, Cell::At(cell) if cells.holds(Cell::At(cell))))?;
            census.readmit(share.meta.census_fold())?;
            meta = meta.with_generation_floors(giver.meta.generation_floors())
                .with_merged_row_addresses(&giver.meta, cells, place)?;
            resident.push((giver, cells.clone()));
        }
        let shares: Vec<_> = resident.iter().map(|(giver, cells)| (giver.catalog().as_ref(), cells.clone())).collect();
        let catalog = catalog.compose_flushed_handoff(at, place, &shares).map_err(|CatalogRefusal(decision)| Anomaly::from_code(
            crate::errors::MERGE_COMPOSE, format!("The catalog cannot compose flushed shares for Place {}: {decision:?}", place.0),
        ))?;
        let mut view = TrieCatalog::default().with_cataloged_retirements(catalog.retired_tables());
        for table in catalog.tables() {
            if let Some(tries) = catalog.resident_tries(table) {
                view = view.with_live_tries(table.clone(), scan_tries(&tries, &meta)?, meta.head().system_time)?;
            }
        }
        let snapshot = snapshot.with_trie_catalog(Arc::new(view));
        let meta = meta.with_census_fold(census);
        Ok(Self::new(snapshot, Arc::new(catalog), Arc::new(meta)))
    }

    /// This head with the merge whose `Place` at `place` moves `moved` into it pending in its catalog (SHARD-v2 R60 P1 §3,
    /// [`BoundedCatalog::with_pending_merge`]): what home folds beside the `Place` in its placement map.
    pub fn with_pending_merge(&self, place: Version, moved: rtdb_value::cell::CellMask) -> Self {
        if moved.is_empty() { return self.clone(); }
        self.clone().with_catalog(Arc::new(self.catalog().with_pending_merge(place, moved)))
    }

    /// The tables whose leaves `step` needs resident to fold `event`.
    pub fn touched_tables(&self, event: &CatalogEvent) -> Vec<TableRef> {
        match event {
            CatalogEvent::Publish(record) =>
                self.snapshot().table_catalog().table_of(record.publication().table_oid).cloned().into_iter().collect(),
            CatalogEvent::Removed(_) => self.catalog().tables().cloned().collect(),
            CatalogEvent::BatchTouch { .. } | CatalogEvent::Erase(_) | CatalogEvent::Floor(_) | CatalogEvent::TableFloor { .. }
            | CatalogEvent::Advance | CatalogEvent::DropSketches(_) => Vec::new(),
        }
    }

    /// Applies an ordered catalog event with its authenticated leaves loaded on demand.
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
        let catalog = self.with_staged_allocations()?.step(at, event)
            .map_err(|refusal| Anomaly::from_code(crate::errors::HEAD_STEP, format!("The catalog refused an event: {:?}", refusal.0)))?;
        self.with_catalog_event(catalog, event)
    }

    /// The catalog with the oids this head's staged transactions allocated, which the database's one allocator gave in
    /// transaction order: what a flush names its tables' oids from.
    pub fn with_staged_allocations(&self) -> Result<BoundedCatalog> {
        self.catalog().with_allocations_of(self.snapshot().table_catalog())
    }

    /// `catalog` with the statistics of the rows a flush's `Publish` of `table` moved out of the live index folded into
    /// its stats page: the row count, the column types and the column sketches under the lineage's stats seed.
    /// Writer and follower fold the same frozen rows, so their stats pages agree.
    fn with_tail_statistics(&self, catalog: BoundedCatalog, table: &TableRef, lo: Version, hi: Version) -> Result<BoundedCatalog> {
        let tx = |at: Version| i64::try_from(at.0).map(TxId)
            .map_err(|_| Anomaly::from_code(crate::errors::HEAD_STEP, "A publication tail exceeds the transaction id range"));
        let tail = self.live().tail_tables(table, tx(lo)?, tx(hi)?);
        if tail.is_empty() { return Ok(catalog); }
        let seed = self.snapshot().lineage_keys().stats_seed();
        let mut delta = crate::catalog::TableMeta::default();
        let mut erased = false;
        for live in &tail {
            let (metadata, _reservation) = live.block_metadata(seed)?;
            delta = delta.fold(&metadata)?;
            erased |= live.holds_erase()?;
        }
        // Rows the tail holds from before an erase, or from before a drop of an inherited erase's sketches, may be the
        // erased ones, which a sketch must not take in.
        if catalog.last_erase(table).is_some_and(|erase| erase > lo) { delta.hlls.clear(); }
        let dropped = catalog.table_catalog().metadata(table).and_then(|meta| meta.sketches_dropped);
        if dropped.is_some_and(|drop| drop.at > lo) { delta.hlls.clear(); }
        // A Classic erase folds no catalog `Erase`, so its tail is where the table's sketches are dropped.
        let registry = if erased {
            delta.hlls.clear();
            catalog.table_catalog().without_sketches(table)
        } else {
            catalog.table_catalog().as_ref().clone()
        };
        let sketched = !delta.hlls.is_empty();
        let schema = registry.fold(&std::collections::BTreeMap::from([(table.clone(), delta)]))?;
        let schema = if sketched { schema.with_sketches_changed(table) } else { schema };
        Ok(catalog.with_table_catalog(Arc::new(schema)))
    }

    fn with_catalog_event(&self, catalog: BoundedCatalog, event: &CatalogEvent) -> Result<Self> {
        let before = self.snapshot().trie_catalog_ref();
        let published = match event {
            CatalogEvent::Publish(record) => Some(catalog.published_table(record).map_err(|refusal|
                Anomaly::from_code(crate::errors::HEAD_STEP, format!("The catalog folded a publication it cannot resolve: {:?}", refusal.0)))?.clone()),
            _ => None,
        };
        let view = match (event, &published) {
            (CatalogEvent::Publish(_), Some(table)) => match catalog.resident_tries(table) {
                Some(tries) => Arc::new(before.with_live_tries(table.clone(), scan_tries(&tries, &self.meta)?, self.cut().system_time)?),
                // A reader that follows successors drops the table from the view; its next read loads it through
                // `make_resident`, which follows them.
                None => Arc::new(before.retaining(|resident| resident != table)),
            }
            _ => Arc::clone(before),
        };
        let absorbed = match event {
            CatalogEvent::Publish(record) => match record.publication().tail {
                Some((_, hi)) => absorbed(self.live(), &catalog, hi)?,
                None => None,
            },
            _ => None,
        };
        let catalog = match event {
            CatalogEvent::Publish(record) => match record.publication().tail {
                Some((lo, hi)) => match &published {
                    Some(table) => self.with_tail_statistics(catalog, table, lo, hi)?,
                    None => catalog,
                },
                None => catalog,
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
                if registry == **catalog.table_catalog() { catalog } else { catalog.with_table_catalog(Arc::new(registry)) }
            }
            _ => catalog,
        };
        let catalog = match (event, &published) {
            (CatalogEvent::Publish(record), Some(table)) if record.publication().absorbs_erase.is_some() => {
                let absorbed = catalog.absorbed_sketches(record).ok_or_else(|| Anomaly::from_code(crate::errors::HEAD_STEP,
                    "An erase-absorbing publication was folded before its outputs' column sketches were read"))?;
                let registry = catalog.table_catalog().with_sketches_joined(table, absorbed.sketches())?;
                if registry == **catalog.table_catalog() { catalog } else { catalog.with_table_catalog(Arc::new(registry)) }
            }
            _ => catalog,
        }.without_absorbed_sketches();
        let live = absorbed.map_or_else(|| Arc::clone(self.snapshot().live_ref()), Arc::new);
        let snapshot = Snapshot::new(view, Arc::clone(catalog.table_catalog()), live, self.snapshot().lineage_keys().clone())
            .with_lineage_erasures(Arc::clone(self.snapshot().lineage_erasures()));
        let next = Self::new(snapshot, Arc::new(catalog), Arc::clone(&self.meta));
        debug_assert_eq!(next.meta.census_aggregate(), self.meta.census_aggregate());
        Ok(next)
    }
}

/// The live index without the rows at or below `hi`, once every table holding such rows has published them.
#[async_trait::async_trait]
impl crate::snapshot::ReadBasis for HeadState {
    fn snapshot(&self) -> &Snapshot { HeadState::snapshot(self) }
    fn cut(&self) -> Cut { HeadState::cut(self) }
    fn check_not_undone(&self, position: u64) -> Result<()> { self.meta.check_not_undone(position) }
    fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64 { self.meta.surviving_position_at(position, time) }

    fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef> {
        HeadState::unresident(self, tables)
    }

    fn shard_placement(&self) -> &crate::history::ShardPlacement { self.meta.shard_placement() }

    async fn make_resident(&self, tables: &[TableRef]) -> Result<Self> {
        HeadState::make_resident(self, tables).await
    }
}

impl HeadState {
    /// Checks the erase premise of the particular observation under this admitted head.
    pub fn check_answer_erasure(&self, erasure: &rtdb_typed::recorded_answer::AnswerErasure) -> Result<()> {
        let masks = self.snapshot().lineage_erasures();
        erasure.check(
            |unit| masks.closes(&unit.0) || self.meta.shard_placement().is_unit_erased(&unit.0),
            |table, version| crate::index::hidden(masks, table, version),
        )
    }

    pub fn erasure_fingerprint(&self) -> [u8; 32] {
        use rtdb_fold_core::erasure::{EraseBasis, EraseHead};
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(self.erase_masks().read_fingerprint());
        for (position, time) in self.erases_above(0) {
            digest.update(position.to_be_bytes());
            digest.update(time.0.to_be_bytes());
        }
        digest.finalize().into()
    }
}

impl rtdb_fold_core::erasure::EraseBasis for HeadState {
    fn erase_position(&self) -> u64 { self.cut().basis.position() }
    fn erase_masks(&self) -> Arc<rtdb_fold_core::erasure::LineageErasures> { crate::read::masks(self) }
}

impl rtdb_fold_core::erasure::EraseHead for HeadState {
    fn erases_above(&self, position: u64) -> Vec<(u64, Timestamp)> { self.meta.erasure().erases_above(position) }
}

fn absorbed(live: &LiveIndex, catalog: &BoundedCatalog, hi: Version) -> Result<Option<LiveIndex>> {
    let tx_id = i64::try_from(hi.0).map(TxId)
        .map_err(|_| Anomaly::from_code(crate::errors::HEAD_STEP, "A publication tail exceeds the transaction id range"))?;
    if live.flushed().is_some_and(|flushed| flushed.tx_id >= tx_id)
        || !live.tables_through(tx_id).iter().all(|table| catalog.flushed(table).is_some_and(|flushed| flushed >= hi))
    {
        return Ok(None);
    }
    let system_time = live.batch_times().get(&hi.0).copied()
        .or_else(|| live.latest_completed_tx().map(|key| key.system_time))
        .unwrap_or(Timestamp(0));
    live.absorb(TransactionKey { tx_id, system_time }).map(Some)
}

/// The files of `tries` as a scan reads them, each fork ancestor's under the cap `meta` records for it.
fn scan_tries(tries: &TableTries, meta: &DbHead) -> Result<Vec<CatalogTrie>> {
    tries.files().iter().map(|file| {
        Ok(CatalogTrie::published(&file.descriptor)?.with_first(file.first)
            .with_fork_cap(meta.lineage().inherited_cap(file.capped_at)).with_owned(file.serving_cells.clone()))
    })
        .collect()
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectRead;
    use std::collections::BTreeMap;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use crate::catalog::{PublishRecord, proto::publication};
    use rtdb_format::table_keys::TrieKey;
    use {
        rtdb_value::{id::EntityId, time::Interval, logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value, coord::Version},
        rtdb_value::object::{ObjectName, ObjectRef}, crate::catalog::publish::Publication,
    };

    use super::*;
    use crate::live::{StagedWrite, TableWrite};
    use crate::live::IndexBatch;

    /// Publishes `bytes` as the unit `key`, sealed, and answers what was stored.
    async fn put_unit(store: &Arc<UnitStore>, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes) -> rtdb_unit_store::StoredUnit {
        let name = rtdb_unit_store::unit_name::UnitName::new(key.clone()).unwrap();
        store.put_unit(&name, &rtdb_seal::layout::FIXED, bytes).await.unwrap()
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }
    fn other() -> TableRef { TableRef::new("public", "other") }
    fn registry() -> TableCatalog {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        empty(&store).catalog().table_catalog().with_entries_for([docs(), other()]).unwrap()
    }

    fn event(table: &TableRef, id: i64) -> StoredEvent {
        StoredEvent { position: None, origin: None, commit_position: 0, key_check: None, entity_key: None, iid: rtdb_keys::memory::lineage_keys().table(table).of(&EntityId::Integer(id)),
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
        let publication = Publication { table_oid: registry().entry(&table).unwrap().oid, base: rtdb_value::coord::Lsn(0), inputs: vec![], tail: Some((Version(0), Version(hi))), outputs: vec![output],
            drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap())
    }

    fn empty(store: &Arc<UnitStore>) -> HeadState { empty_with(store, PageCache::new(MemoryBudget::new(1 << 20))) }

    fn empty_with(store: &Arc<UnitStore>, cache: Arc<PageCache>) -> HeadState {
        HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), store, cache, TrieConfig::default(), rtdb_keys::memory::lineage_keys())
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
    fn a_flush_is_visible_to_scans_and_absorbed_once_every_table_has_published_it() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (first, both) = flushed_head(&store);
        assert_eq!(first.snapshot().trie_entries(&docs()).len(), 1);
        assert_eq!(first.live().row_count(), 2, "the other table's rows stay live until its own Publish is folded");
        assert_eq!(both.snapshot().trie_entries(&docs()).len(), 1);
        assert_eq!(both.snapshot().trie_entries(&other()).len(), 1);
        assert_eq!(both.live().row_count(), 0);
        assert_eq!(both.live().flushed().map(|key| key.tx_id), Some(TxId(2)));
    }

    #[test]
    fn restore_requires_flushed_rows_and_caps_each_resident_table() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (mut first, mut both) = flushed_head(&store);
        let head = Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(2) };
        let meta = Arc::new(both.meta.advance(head).unwrap());
        first.meta = Arc::clone(&meta);
        both.meta = meta;
        let restore = RestoreRecord { position: 1, cap: Timestamp(1), at: 5, through: 4, root: [9; 32], kept: None, scope_change: None, previous_marker: None };

        assert_eq!(first.restored(restore.clone()).unwrap_err().code, crate::errors::RESTORE_UNFLUSHED);

        let restored = both.restored(restore).unwrap();
        assert_eq!(restored.catalog().at(), Version(5));
        let indexes = restored.snapshot().trie_catalog().restoring_indexes();
        for table in [docs(), other()] {
            assert_eq!(indexes.table(&table), 1);
            assert_eq!(restored.snapshot().trie_entries(&table)[0].fork_cap, Some(crate::meta::ForkCap { at: 5, position: 1, system_time: Timestamp(1) }));
        }
    }

    #[test]
    fn a_scanned_file_carries_its_first_position_so_a_change_feed_skips_files_ending_before_it() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (first, _) = flushed_head(&store);
        let [trie] = first.snapshot().trie_entries(&docs())[..] else { panic!("one flushed file") };
        assert_eq!(trie.first, Some(Version(1)), "the file holds the rows of its tail, (0, 2]");
        assert_eq!(first.snapshot().trie_entries_covering(&docs(), Version(0), Version(2)).len(), 1);
        assert!(first.snapshot().trie_entries_covering(&docs(), Version(2), Version(9)).is_empty(), "the file ends at the feed's start");
        assert!(first.snapshot().trie_entries_covering(&docs(), Version(1), Version(1)).is_empty());
        let later = (*trie).clone().with_first(Version(2));
        assert!(!later.covers(Version(0), Version(1)));
        assert!(later.covers(Version(0), Version(2)));
    }

    /// A successor that reads every file's metadata under its data object's name, so a test sees which descriptor a
    /// view holds.
    #[derive(Debug)]
    struct Followed;

    #[async_trait::async_trait]
    impl crate::catalog::Successors for Followed {
        async fn follow(&self, file: &Arc<publication::File>) -> Result<Arc<publication::File>> {
            let mut followed = file.as_ref().clone();
            followed.metadata.as_mut().expect("a metadata object").name = followed.data.as_ref().and_then(|data| data.name.clone());
            Ok(Arc::new(followed))
        }
    }

    /// Whether `head`'s view names a file of `docs` as published, past its successor.
    fn reads_unfollowed(head: &HeadState) -> bool {
        head.snapshot().trie_entries(&docs()).iter().any(|trie| match &trie.objects {
            crate::catalog::TrieObjects::Published { data, metadata, .. } => metadata.name != data.name,
            crate::catalog::TrieObjects::Keyed => true,
        })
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
        assert_eq!(resident.snapshot().trie_entries(&docs()).len(), 1, "a resident head reads the file");
        assert!(!reads_unfollowed(&resident), "through its successor");
    }

    #[tokio::test]
    async fn ordered_catalog_apply_returns_the_replay_noop() {
        use crate::catalog::Decision;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, both) = flushed_head(&store);
        let before = both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest().unwrap();
        let event = flush(docs(), 2, 10);
        let verdict = both.apply_catalog_event(Version(5), &event).await.unwrap();
        assert!(matches!(verdict, CatalogApplyOutcome::Unchanged(CatalogRefusal(Decision::AlreadyApplied))));
        assert_eq!(both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest().unwrap(), before);
        assert_eq!(both.catalog().at(), Version(4));
        assert_eq!(both.snapshot().trie_entries(&docs()).len(), 1);
    }

    #[tokio::test]
    async fn an_installed_table_enters_the_scan_view_once_made_resident() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, both) = flushed_head(&store);
        let bare = both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_value::coord::Lsn(4)).unwrap();
        for (key, bytes) in bare.objects().unwrap() { put_unit(&store, &key, bytes).await; }
        assert!(HeadState::install(bare.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys()).await.is_err(),
            "an image without fold metadata cannot be resumed");
        let delta = both.image().unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_value::coord::Lsn(4)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

        let cache = PageCache::new(MemoryBudget::new(1 << 20));
        let install = || HeadState::install(delta.root().unwrap(), &store, Arc::clone(&cache), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys());
        let head = install().await.unwrap();
        assert_eq!(head.cut(), both.cut(), "the fold metadata is restored from the root");
        let limits = HeadLimits { tables: 3, ..HeadLimits::default() };
        assert_eq!(head.meta.limits(), HeadLimits::default(), "limits are not part of the image");
        assert_eq!(head.with_limits(limits).meta.limits(), limits);
        assert!(head.snapshot().trie_entries(&docs()).is_empty(), "an installed table's leaves are not read until a request needs them");
        let resident = head.make_resident(&[docs()]).await.unwrap();
        assert_eq!(resident.snapshot().trie_entries(&docs()).len(), 1);
        assert!(resident.snapshot().trie_entries(&other()).is_empty());
        let opened_again = install().await.unwrap();
        assert!(opened_again.snapshot().trie_entries(&docs()).is_empty(), "a warm table cache does not make the attachment hold the leaves");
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
        let (taints, _notice) = crate::catalog::Taint::erased(Version(5), Timestamp(5), vec![(docs(), event(&docs(), 2).iid, 0)]);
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
        let bytes = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap().0.write().unwrap();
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
            outputs: vec![output], drop_markers_below: None, absorbs_erase: Some(Version(5)), horizon: None };
        (CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap()), key)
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
        assert_eq!(replayed.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest().unwrap(),
            applied.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest().unwrap());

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
        assert_eq!(meta.sketches_dropped, Some(crate::catalog::SketchDrop { at: Version(1_000), through: Timestamp(5) }));
        assert_eq!(dropped.snapshot().column_sketches(&docs()).map(BTreeMap::len), Some(0),
            "planning reads the table's sketches again once its log drops them for the erase");
    }

    /// SHARD-v2 R60 P1 §4 (unrun): a birth's census is each listing's share summed, moments at zero; no listing is refused.
    #[test]
    fn a_birth_census_sums_each_listing_s_share() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let (_, flushed) = flushed_head(&store);
        let all: &dyn Fn(rtdb_value::cell::Cell) -> bool = &|_| true;
        let none: &dyn Fn(rtdb_value::cell::Cell) -> bool = &|_| false;
        let alone = HeadState::birth_census(&[(&flushed, all)]).unwrap();
        assert_eq!(alone.aggregate(), flushed.census_for_split_receiver(|_| true).unwrap().meta.census_fold().aggregate());
        let joined = HeadState::birth_census(&[(&flushed, all), (&empty(&store), none)]).unwrap();
        assert_eq!(joined.aggregate(), alone.aggregate(), "a listing whose share holds no row adds nothing");
        assert_eq!(HeadState::birth_census(&[]).unwrap_err().code.name, crate::errors::BIRTH_COMPOSE.name);
    }

    #[tokio::test]
    async fn merge_adoption_reopens_signed_keyed_receipts_from_both_owners() -> Result<()> {
        use crate::sections::{KeyedRowAddress, RowAddress, RowAddresses};
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        use rtdb_typed::changes::KeySelector;
        use rtdb_value::cell::{Cell, CellMask, CellRange, KeyHashRange};
        use rtdb_value::coord::{Cut as Basis, TimedCut};
        use rtdb_value::id::Iid;

        let store = rtdb_unit_store::memory::writer();
        let base = empty(&store);
        let table = docs();
        let moved = CellMask::of([CellRange::new(10, Some(20))?]);
        let ranges = vec![PlaceRange::Cells { start: 10u64.to_be_bytes(), end: Some(20u64.to_be_bytes()) }];
        let positioned = |at, rows: &[(u32, u64, u8)]| {
            let addresses = rows.iter().map(|&(owner, cell, id)| (
                RowAddress { table: table.clone(), cell: Cell::At(cell), owner, governed: owner != 0 }, [id; 32],
            )).collect();
            let keyed = rows.iter().map(|&(_, _, id)| KeyedRowAddress {
                writer_receipt: [id; 32], iid: Iid([id; 16]), place_digest: Iid([7; 16]),
                row_hash: u32::from(id), column_coordinates: [("tenant".to_owned(), u32::from(id))].into(),
            }).collect();
            RowAddresses::from_writer([1; 16], Version(at), addresses)?.with_keyed_rows(keyed)
        };
        let at = |version| TimedCut { basis: Basis::new([1; 16], version), system_time: Timestamp(version as i64) };
        let owner = |shard, at, meta: &DbHead| meta.fold_shard_record(
            &ShardRecord::Place { places: ranges.clone(), shard, epoch: 1, seat: None }, at,
        );
        // Unrun fixture assumes the in-memory catalog composes a merge with signed receipt stock and no files.
        let mut own = owner(ShardId(1), 1, &base.meta)?.advance(at(2))?;
        own.record_row_addresses(positioned(2, &[(0, 9, 1)])?)?;
        let own = owner(ShardId::HOME, 5, &own)?;
        let mut given = base.meta.advance(at(2))?;
        given.record_row_addresses(positioned(2, &[(1, 11, 2), (1, 21, 3)])?)?;
        let mut given = given.advance(at(3))?;
        let late_route = positioned(3, &[(1, 12, 4)])?;
        given.record_row_addresses(late_route.clone())?;
        let giver = base.clone().with_meta(Arc::new(given));
        let receiver = base.with_meta(Arc::new(own)).with_pending_merge(Version(5), moved);
        let composed = receiver.composed(Version(5), Version(6), &giver).await?;
        let repeated = composed.composed(Version(5), Version(7), &giver).await?;
        let reopened = DbHead::restore(&repeated.meta.snapshots()?, &crate::catalog::roots::host_inventory())?;
        assert_eq!(reopened.head().basis.version(), Version(2));
        assert_eq!(reopened.index().row_addresses(Version(3)..=Version(3)).next(), Some(&late_route));
        let range = KeyHashRange::new(1, 5).unwrap();
        let receipts: Vec<_> = reopened.index().keyed_row_addresses(
            &table, Iid([7; 16]), range, &KeySelector::DeclaredColumn("tenant".to_owned()), std::ops::Bound::Unbounded, Version(5),
        ).map(|(at, row)| (at, row.writer_receipt)).collect();
        assert_eq!(receipts, [(Version(2), [1; 32]), (Version(2), [2; 32]), (Version(3), [4; 32])]);
        Ok(())
    }

    #[tokio::test]
    async fn composition_registers_staged_and_giver_tables_without_unregistered_refusal() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let mut receiver = empty(&store);
        let batch = IndexBatch::copy_events(&[event(&docs(), 1)], &StructFields::new(), &memory).unwrap();
        let staged = StagedWrite::new(
            TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) },
            None,
            BTreeMap::from([(docs(), TableWrite::new(StructFields::new(), Some(batch)))]),
        ).unwrap();
        let applied = receiver.snapshot().with_applied(&staged).unwrap();
        receiver = receiver.with_snapshot(applied);
        let staged_oid = receiver.snapshot().table_catalog().entry(&docs()).unwrap().oid;
        assert!(receiver.catalog().table_catalog().entry(&docs()).is_none());

        let (taints, _) = crate::catalog::Taint::erased(Version(2), Timestamp(2), vec![(docs(), event(&docs(), 1).iid, 0)]);
        let giver_tainted = receiver.step(Version(2), &taints[0]).unwrap();
        let mut expected_census = crate::census::CensusFold::empty(rtdb_format::census::CensusRegister::ungrouped());
        expected_census.advance(Timestamp(35_000)).unwrap();

        let all = rtdb_value::cell::CellMask::all();
        let unpending = receiver.composed_with_census(Version(4), Version(5), &giver_tainted, expected_census.clone()).await.err().expect("no merge is pending");
        assert_eq!(unpending.code.name, crate::errors::MERGE_COMPOSE.name, "an Adopted composes only a merge whose Place folded");
        let pending = receiver.with_pending_merge(Version(4), all.clone()).with_pending_merge(Version(6), all);
        let after_taint = pending.composed_with_census(Version(4), Version(5), &giver_tainted, expected_census.clone()).await.unwrap();
        assert_eq!(after_taint.catalog().table_catalog().entry(&docs()).unwrap().oid, staged_oid);
        assert_eq!(after_taint.meta.census_fold().moment_time(), Timestamp(35_000));
        assert!(after_taint.catalog().merge_composed(Version(4)));
        let again = after_taint.composed(Version(4), Version(7), &giver_tainted).await.unwrap();
        assert_eq!(again.catalog().top_digest().unwrap(), after_taint.catalog().top_digest().unwrap(), "a composed merge folds once");

        let (_, giver_flushed) = flushed_head(&store);
        let renamed = Arc::new(giver_flushed.catalog().with_catalog_id(SpaceId([4; 32])));
        let giver = giver_flushed.with_catalog(renamed);
        let after_flush = after_taint.composed_with_census(Version(6), Version(7), &giver, expected_census).await.unwrap();
        assert_eq!(after_flush.catalog().table_catalog().entry(&docs()).unwrap().oid, staged_oid);
        assert!(after_flush.catalog().table_catalog().entry(&other()).is_some());
        assert!(after_flush.snapshot().table_catalog().entry(&other()).is_some());
        assert!(after_flush.snapshot().trie_entries(&docs()).is_empty() && after_flush.snapshot().trie_entries(&other()).is_empty(),
            "a table placed at Home has no cells to move: the giver's stale copy of it is never read");
        assert!(after_flush.with_staged_allocations().is_ok());
    }
}
