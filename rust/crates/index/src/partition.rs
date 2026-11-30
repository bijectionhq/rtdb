use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use rtdb_format::{catalog::{BlockCatalog, TableBlock}, keys::TrieKey};
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, BlockIndex, ReplicaPosition, Result, TableRef, Timestamp, TransactionKey, TxId};

use crate::{CatalogCut, CatalogTrie, LiveIndex, PreparedLiveBlock, PreparedLiveTable, ServingSearch, Snapshot, StagedWrite, TableCatalog, TableMeta, TrieCatalog, TrieState};

mod read_selection;

#[derive(Clone, Copy, Debug)]
enum CatalogPublication {
    Untracked,
    Installed(CatalogCut),
    Suspended,
}

#[derive(Clone, Debug)]
pub struct PartitionValue {
    trie_catalog: Arc<TrieCatalog>,
    checkpoint_tries: Option<Arc<CheckpointTries>>,
    table_catalog: Arc<TableCatalog>,
    live: Arc<LiveIndex>,
    sealed: Option<Arc<LiveIndex>>,
    live_snapshot: Option<Arc<LiveIndex>>,
    catalog_publication: CatalogPublication,
}

impl PartitionValue {
    pub fn loaded(trie_catalog: TrieCatalog, table_catalog: TableCatalog, config: TrieConfig) -> Result<Self> {
        let trie_catalog = trie_catalog.with_naming_epoch(table_catalog.block().map_or(0, BlockCatalog::naming_epoch));
        let block_index = BlockIndex(table_catalog.block_index().map_or(-1, |index| index.0).checked_add(1).ok_or_else(|| invalid("Block index exhausted"))?);
        let latest_completed_tx = table_catalog.block().and_then(BlockCatalog::latest_completed_tx);
        let checkpoint_tries = table_catalog.block_index().map(|_| Arc::new(CheckpointTries::capture(&trie_catalog)));
        Ok(Self { trie_catalog: Arc::new(trie_catalog), checkpoint_tries, table_catalog: Arc::new(table_catalog),
            live: Arc::new(LiveIndex::new(block_index, latest_completed_tx, config)), sealed: None, live_snapshot: None, catalog_publication: CatalogPublication::Untracked })
    }
    pub fn trie_catalog(&self) -> &Arc<TrieCatalog> { &self.trie_catalog }
    pub fn table_catalog(&self) -> &Arc<TableCatalog> { &self.table_catalog }
    pub fn live(&self) -> &Arc<LiveIndex> { &self.live }
    pub fn live_row_count(&self) -> u64 {
        self.live.block_row_count().saturating_add(self.sealed.as_ref().map_or(0, |sealed| sealed.block_row_count()))
    }
    pub fn live_batch_bytes(&self) -> u64 {
        self.live.live_batch_bytes().saturating_add(self.sealed.as_ref().map_or(0, |sealed| sealed.live_batch_bytes()))
    }
    pub fn snapshot(&self) -> Snapshot { self.snapshot_with_live(&self.live) }

    pub fn retains_trie(&self, table: &TableRef, key: &TrieKey) -> bool {
        self.trie_catalog.trie(table, key).is_some()
            || self.checkpoint_tries.as_ref().is_some_and(|checkpoint| checkpoint.requires(table, key))
    }

    fn snapshot_with_live(&self, live: &Arc<LiveIndex>) -> Snapshot {
        let cut = match self.catalog_publication {
            CatalogPublication::Installed(cut) => Some(cut),
            CatalogPublication::Untracked | CatalogPublication::Suspended => None,
        };
        Snapshot::with_applied_generations(Arc::clone(&self.trie_catalog), Arc::clone(&self.table_catalog),
            Arc::clone(live), self.sealed.clone()).with_catalog_cut(cut)
    }
}

#[derive(Debug)]
struct CheckpointTries {
    tries: BTreeMap<TableRef, BTreeSet<TrieKey>>,
    search: BTreeMap<TableRef, BTreeSet<[u8; 32]>>,
    entity_directories: BTreeMap<TableRef, rtdb_format::log::proto::EntityDirectoryRoot>,
    term_directories: BTreeMap<TableRef, Vec<rtdb_format::log::proto::TermDirectoryRoot>>,
}

impl CheckpointTries {
    fn capture(catalog: &TrieCatalog) -> Self {
        let tries = catalog.tables().map(|table| {
            let keys = catalog.iter_tries(table)
                .filter(|trie| matches!(trie.state, TrieState::Live | TrieState::Nascent))
                .map(|trie| trie.key.clone()).collect();
            (table.clone(), keys)
        }).collect();
        let search = catalog.tables().map(|table| {
            (table.clone(), catalog.search_runs(table).filter_map(|run| run.identity().ok()).collect())
        }).collect();
        let entity_directories = catalog.tables().filter_map(|table| Some((table.clone(), catalog.entity_directory(table)?.clone()))).collect();
        let term_directories = catalog.tables().map(|table| (table.clone(), catalog.term_directories(table).cloned().collect())).collect();
        Self { tries, search, entity_directories, term_directories }
    }

    fn requires(&self, table: &TableRef, key: &TrieKey) -> bool {
        self.tries.get(table).is_some_and(|keys| keys.contains(key))
    }
}

#[derive(Clone, Debug)]
pub struct BlockPreparation {
    captured: Arc<PartitionValue>,
    metadata: Arc<Mutex<Option<Arc<PreparedBlockMetadata>>>>,
    prepared: Option<Arc<PreparedLiveBlock>>,
}

#[derive(Debug, Default)]
struct PreparedBlockMetadata {
    tables: BTreeMap<TableRef, TableMeta>,
    hll_reservations: Vec<Arc<rtdb_columnar::MemoryReservation>>,
}

/// A funded table sketch computed from a particular captured block.
pub struct PreparedTableMetadata {
    captured: Arc<PartitionValue>,
    table: TableRef,
    metadata: TableMeta,
    reservation: Option<Arc<rtdb_columnar::MemoryReservation>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableBlockStage {
    TrieOverlay,
    TableFold,
    BlockAssembly,
}

impl BlockPreparation {
    fn capture(captured: Arc<PartitionValue>) -> Self {
        Self { captured, metadata: Arc::new(Mutex::new(None)), prepared: None }
    }

    pub fn block_index(&self) -> BlockIndex { self.captured.live.block_index() }
    pub fn value(&self) -> &Arc<PartitionValue> { &self.captured }

    pub fn with_live_preparation(mut self, prepared: Option<Arc<PreparedLiveBlock>>) -> Self {
        self.prepared = prepared.filter(|prepared| prepared.block_index() == self.block_index());
        self
    }

    pub fn prepared_table(&self, table: &TableRef) -> Option<&PreparedLiveTable> {
        self.prepared.as_ref()?.table(table)
    }

    fn metadata(&self) -> Result<Arc<PreparedBlockMetadata>> {
        self.metadata_with_tables(std::iter::empty())
    }

    /// Computes one captured table's metadata alongside its primary-file writer.
    pub fn prepare_table_metadata(&self, table: &TableRef) -> Result<Option<PreparedTableMetadata>> {
        if self.metadata.lock().is_some() { return Ok(None); }
        let live = self.captured.live.tables().get(table).ok_or_else(|| invalid("Table has no captured block data"))?;
        let previous = self.prepared_table(table).and_then(|prepared| prepared.sketches_for(live));
        let (metadata, reservation) = live.block_metadata_with_sketches(previous)?;
        Ok(Some(PreparedTableMetadata { captured: Arc::clone(&self.captured), table: table.clone(), metadata, reservation }))
    }

    /// Retains the completed group and computes any remaining tables from the same capture.
    pub fn retain_table_metadata(&self, prepared: impl IntoIterator<Item = PreparedTableMetadata>) -> Result<()> {
        self.metadata_with_tables(prepared).map(|_| ())
    }

    fn metadata_with_tables(
        &self, prepared: impl IntoIterator<Item = PreparedTableMetadata>,
    ) -> Result<Arc<PreparedBlockMetadata>> {
        let mut metadata = PreparedBlockMetadata::default();
        for table in prepared {
            if !Arc::ptr_eq(&self.captured, &table.captured) {
                return Err(invalid("Table metadata belongs to a different block capture"));
            }
            if metadata.tables.insert(table.table, table.metadata).is_some() {
                return Err(invalid("Checkpoint table metadata was prepared twice"));
            }
            metadata.hll_reservations.extend(table.reservation);
        }
        let mut stored = self.metadata.lock();
        if let Some(metadata) = stored.as_ref() { return Ok(Arc::clone(metadata)); }
        for (table, live) in self.captured.live.tables() {
            if let std::collections::btree_map::Entry::Vacant(entry) = metadata.tables.entry(table.clone()) {
                let previous = self.prepared_table(table).and_then(|prepared| prepared.sketches_for(live));
                let (table_metadata, hll_reservation) = live.block_metadata_with_sketches(previous)?;
                entry.insert(table_metadata);
                metadata.hll_reservations.extend(hll_reservation);
            }
        }
        let metadata = Arc::new(metadata);
        *stored = Some(Arc::clone(&metadata));
        Ok(metadata)
    }

    pub fn table_catalog(&self) -> Result<TableCatalog> {
        self.captured.table_catalog.fold(&self.metadata()?.tables)
    }
    pub fn table_blocks(&self, tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp) -> Result<BTreeMap<TableRef, TableBlock>> {
        self.assemble_table_blocks(tries, as_of, |_| {})
    }

    #[cfg(feature = "checkpoint-bench")]
    pub fn table_blocks_with_stages(
        &self, tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp,
        stage_finished: impl FnMut(TableBlockStage),
    ) -> Result<BTreeMap<TableRef, TableBlock>> {
        self.assemble_table_blocks(tries, as_of, stage_finished)
    }

    fn assemble_table_blocks(
        &self, tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp,
        mut stage_finished: impl FnMut(TableBlockStage),
    ) -> Result<BTreeMap<TableRef, TableBlock>> {
        let mut trie_catalog = self.captured.trie_catalog.as_ref().clone();
        for (table, tries) in tries { trie_catalog = trie_catalog.with_tries(table.clone(), tries.clone(), as_of)?; }
        stage_finished(TableBlockStage::TrieOverlay);
        let catalog = self.table_catalog()?;
        stage_finished(TableBlockStage::TableFold);
        let blocks = catalog.tables().iter().map(|(table, meta)| {
            let mut partitions = trie_catalog.partitions(table)?;
            preserve_sealed_term_directories(tries.get(table).into_iter().flatten(), &mut partitions);
            let block = meta.to_block(partitions)?;
            let block = trie_catalog.with_entity_directory(table, block);
            let block = trie_catalog.with_search_manifest(table, block);
            Ok((table.clone(), trie_catalog.with_retirement(table, trie_catalog.with_term_directories(table, block))))
        }).collect();
        stage_finished(TableBlockStage::BlockAssembly);
        blocks
    }
}

fn preserve_sealed_term_directories<'a>(tries: impl Iterator<Item = &'a CatalogTrie>,
    partitions: &mut [rtdb_format::block::proto::Partition]) {
    for trie in tries {
        let key = trie.key.to_string();
        let Some(detail) = partitions.iter_mut().flat_map(|partition| &mut partition.tries)
            .find(|detail| detail.trie_key() == key) else { continue; };
        // A retry needs the original CAS, which the checkpoint's resulting root cannot reconstruct.
        detail.artefacts.extend(trie.artefacts.iter()
            .filter(|record| rtdb_format::term_directory::sealed_change(record).is_some()).cloned());
    }
}

/// The catalog a collection cycle selects garbage from.
/// Readers register nothing: a trie superseded before the garbage-as-of horizon is eligible whatever catalog an
/// in-flight read captured, as in XTDB. Only the recorded checkpoint, which recovery restores, protects a trie.
pub struct TrieCollection {
    current: Arc<PartitionValue>,
}

impl TrieCollection {
    pub fn current(&self) -> &PartitionValue { &self.current }

    pub fn eligible(&self, table: &TableRef, as_of: Timestamp) -> Vec<TrieKey> {
        self.current.trie_catalog().garbage_tries(table, as_of).into_iter()
            .filter(|candidate| !self.protected(table, &candidate.key))
            .map(|trie| trie.key.clone()).collect()
    }

    pub fn eligible_receipt_l0(&self, table: &TableRef, as_of: Timestamp) -> impl Iterator<Item = &TrieKey> {
        self.current.trie_catalog().iter_tries(table).filter(move |trie| {
            table.stores_expiring_transaction_metadata() && trie.key.level() == 0
                && matches!(trie.state, TrieState::Garbage { as_of: time } if time <= as_of)
                && !self.protected(table, &trie.key)
        }).map(|trie| &trie.key)
    }

    pub fn eligible_l0_artefacts(&self, table: &TableRef, as_of: Timestamp) -> impl Iterator<Item = &TrieKey> {
        self.current.trie_catalog().iter_tries(table).filter(move |trie| {
            trie.key.level() == 0 && matches!(trie.state, TrieState::Garbage { as_of: time } if time <= as_of)
                && !trie.artefacts.is_empty()
                && !self.protected(table, &trie.key)
        }).map(|trie| &trie.key)
    }

    pub fn eligible_search_runs(&self, table: &TableRef, as_of: Timestamp) -> impl Iterator<Item = &rtdb_format::log::proto::SearchRun> {
        self.current.trie_catalog().retired_search_runs(table).filter_map(move |retired| {
            if retired.released() || retired.superseded_at() > as_of.0 { return None; }
            let run = retired.run.as_ref()?;
            let id = run.identity().ok()?;
            let checkpoint = self.current.checkpoint_tries.as_ref().and_then(|checkpoint| checkpoint.search.get(table));
            (!checkpoint.is_some_and(|keys| keys.contains(&id))).then_some(run)
        })
    }

    pub fn eligible_search_tombstones(&self, table: &TableRef) -> impl Iterator<Item = &rtdb_format::log::proto::RetiredSearchRun> {
        self.current.trie_catalog().retired_search_runs(table).filter(move |retired| {
            if !retired.abandoned() || !retired.released() { return false; }
            let Some(settled_at) = retired.settled_at_replica_msg_id else { return false; };
            let Some(id) = retired.run.as_ref().and_then(|run| run.identity().ok()) else { return false; };
            self.current.trie_catalog().search_tombstone_settled_at(table, &id) == Some(settled_at)
        })
    }

    pub fn held_entity_directories<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a rtdb_format::log::proto::EntityDirectoryRoot> + 'a {
        self.current.trie_catalog().entity_directory(table).into_iter()
            .chain(self.current.checkpoint_tries.as_ref().and_then(|checkpoint| checkpoint.entity_directories.get(table)))
    }

    pub fn held_term_directories<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a rtdb_format::log::proto::TermDirectoryRoot> + 'a {
        self.current.trie_catalog().term_directories(table)
            .chain(self.current.checkpoint_tries.as_ref().and_then(|checkpoint| checkpoint.term_directories.get(table)).into_iter().flatten())
    }

    fn protected(&self, table: &TableRef, key: &TrieKey) -> bool {
        self.current.checkpoint_tries.as_ref().is_some_and(|checkpoint| checkpoint.requires(table, key))
    }
}

#[derive(Debug)]
pub struct PartitionState {
    value: RwLock<Arc<PartitionValue>>,
    published: Mutex<Option<Arc<PartitionValue>>>,
}

pub struct PreparedWrite {
    predecessor: Arc<LiveIndex>,
    predecessor_catalog: Arc<TableCatalog>,
    next: PartitionValue,
    written: Vec<TableRef>,
}

impl PreparedWrite {
    pub fn snapshot(&self) -> Snapshot { self.next.snapshot() }
}

impl PartitionState {
    pub fn new(initial: PartitionValue) -> Self {
        Self {
            value: RwLock::new(Arc::new(initial)),
            published: Mutex::new(None),
        }
    }
    pub fn empty(config: TrieConfig) -> Result<Self> {
        Ok(Self::new(PartitionValue::loaded(TrieCatalog::default(), TableCatalog::default().with_system_tables()?, config)?))
    }
    pub fn value(&self) -> Arc<PartitionValue> { Arc::clone(&self.value.read()) }

    /// Captures the current catalog for a collection cycle.
    pub fn trie_collection(&self) -> TrieCollection {
        TrieCollection { current: self.value() }
    }

    /// Captures the latest applied state for a reader, including transaction resolution.
    pub fn snapshot(&self) -> Snapshot {
        self.value.read().snapshot()
    }

    /// Captures the version published by the driver at this exact cut.
    /// Mutable state between replica application and publication carries no capture authority.
    pub fn published_snapshot(&self, cut: CatalogCut) -> Option<Snapshot> {
        let value = self.value.read();
        if !matches!(value.catalog_publication, CatalogPublication::Installed(current) if read_selection::catalog_matches_cut(current, cut)) {
            return None;
        }
        let published = self.published.lock();
        Some(published.as_ref()?.snapshot())
    }

    /// Captures the physical catalog and its replica coordinate from one installation.
    pub fn current_published_snapshot(&self) -> Option<Snapshot> {
        let value = self.value.read();
        let CatalogPublication::Installed(_) = value.catalog_publication else { return None; };
        let published = self.published.lock();
        Some(published.as_ref()?.snapshot())
    }

    /// Publishes a prefix after the replica driver has finished installing it.
    /// A reset suspends publication until adoption of its new naming epoch.
    pub fn publish_catalog_cut(&self, cut: CatalogCut) -> Result<()> {
        let mut value = self.value.write();
        match value.catalog_publication {
            CatalogPublication::Suspended => return Ok(()),
            CatalogPublication::Installed(previous) => {
                if cut.storage_version != previous.storage_version || cut.storage_epoch != previous.storage_epoch
                    || cut.replica_epoch != previous.replica_epoch || cut.through < previous.through
                {
                    return Err(invalid("Installed catalog prefix changed history or moved backwards"));
                }
                if cut == previous { return Ok(()); }
            }
            CatalogPublication::Untracked => {}
        }
        let mut next = value.as_ref().clone();
        next.catalog_publication = CatalogPublication::Installed(cut);
        let next = Arc::new(next);
        *self.published.lock() = Some(Arc::clone(&next));
        *value = next;
        Ok(())
    }

    /// The caller's basis barrier runs before this capture; this passive object never waits for log progress.
    pub fn open_snapshot(&self, minimum: Option<TxId>) -> Snapshot {
        let fresh = |live: &LiveIndex| minimum.is_none_or(|minimum| {
            live.latest_completed_tx().is_some_and(|basis| basis.tx_id >= minimum)
        });
        {
            let value = self.value.read();
            if let Some(live) = &value.live_snapshot {
                if fresh(live) { return value.snapshot_with_live(live); }
            }
        }
        let mut value = self.value.write();
        if let Some(live) = &value.live_snapshot {
            if fresh(live) { return value.snapshot_with_live(live); }
        }
        let mut next = value.as_ref().clone();
        next.live_snapshot = Some(Arc::clone(&next.live));
        let snapshot = next.snapshot();
        *value = Arc::new(next);
        snapshot
    }

    pub fn resolving_snapshot(&self, predecessors: &[Arc<StagedWrite>]) -> Result<Snapshot> { self.snapshot().with_staged(predecessors) }

    /// Builds the next live index and table catalog from a captured value, so readers opening snapshots are not held behind the
    /// build, and installs them if neither changed meanwhile. Only that conflict applies again under the lock: a build that
    /// fails against an unchanged value would fail the same way there, so its error is returned.
    pub fn apply(&self, write: &StagedWrite) -> Result<()> {
        if write.tables().values().any(crate::TableWrite::is_adopted_history) { return self.apply_locked(write); }
        let captured = self.value();
        let built = captured.live.apply(write).and_then(|mut live| {
            live.search = None;
            Ok((live, with_entries_for(&captured.table_catalog, write.tables().keys())?))
        });
        let mut value = self.value.write();
        let unchanged = Arc::ptr_eq(&value.live, &captured.live) && Arc::ptr_eq(&value.table_catalog, &captured.table_catalog);
        let (live, table_catalog) = match built {
            Ok(built) if unchanged => built,
            Err(error) if unchanged => return Err(error),
            built => {
                drop((value, built));
                return self.apply_locked(write);
            }
        };
        let mut next = value.as_ref().clone();
        next.live = Arc::new(live);
        next.table_catalog = table_catalog;
        *value = Arc::new(next);
        Ok(())
    }

    fn apply_locked(&self, write: &StagedWrite) -> Result<()> {
        let mut value = self.value.write();
        if write.tables().values().any(crate::TableWrite::is_adopted_history) {
            value.snapshot().require_virgin_adoption(write)?;
        }
        let mut live = value.live.apply(write)?;
        live.search = None;
        let table_catalog = with_entries_for(&value.table_catalog, write.tables().keys())?;
        let mut next = value.as_ref().clone();
        next.live = Arc::new(live);
        next.table_catalog = table_catalog;
        *value = Arc::new(next);
        Ok(())
    }

    pub fn prepare_write(&self, write: &StagedWrite) -> Result<PreparedWrite> {
        let captured = self.value();
        if write.tables().values().any(crate::TableWrite::is_adopted_history) {
            captured.snapshot().require_virgin_adoption(write)?;
        }
        let written: Vec<_> = write.tables().keys().cloned().collect();
        let mut next = captured.as_ref().clone();
        next.live = Arc::new(captured.live.apply(write)?);
        next.table_catalog = with_entries_for(&captured.table_catalog, written.iter())?;
        Ok(PreparedWrite { predecessor: Arc::clone(&captured.live), predecessor_catalog: Arc::clone(&captured.table_catalog), next, written })
    }

    pub fn install_write(&self, mut prepared: PreparedWrite, search: Option<ServingSearch>) -> Result<()> {
        let mut value = self.value.write();
        if !Arc::ptr_eq(&prepared.predecessor, &value.live) {
            return Err(invalid("Prepared search data no longer follows the live index"));
        }
        Arc::make_mut(&mut prepared.next.live).search = search;
        let mut next = value.as_ref().clone();
        next.table_catalog = if Arc::ptr_eq(&prepared.predecessor_catalog, &value.table_catalog) {
            prepared.next.table_catalog
        } else {
            with_entries_for(&value.table_catalog, prepared.written.iter())?
        };
        next.live = prepared.next.live;
        *value = Arc::new(next);
        Ok(())
    }

    pub fn add_tries(&self, additions: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp) -> Result<()> {
        let mut value = self.value.write();
        let mut trie_catalog = value.trie_catalog.as_ref().clone();
        let epoch = trie_catalog.naming_epoch();
        for (table, tries) in additions {
            // A completed job can reach the replica journal after a compactor reset.
            let current = tries.iter().filter(|trie| trie.key.level() == 0 || trie.key.epoch() == epoch);
            trie_catalog = trie_catalog.with_tries(table.clone(), current.cloned(), as_of)?;
        }
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(trie_catalog);
        *value = Arc::new(next);
        Ok(())
    }
    pub fn add_artefacts(&self, table: &TableRef, entries: Vec<(TrieKey, rtdb_format::log::proto::ArtefactRecord)>) {
        self.add_artefacts_at(table, entries, Timestamp(0));
    }

    pub fn add_artefacts_at(&self, table: &TableRef, entries: Vec<(TrieKey, rtdb_format::log::proto::ArtefactRecord)>, as_of: Timestamp) {
        let mut value = self.value.write();
        let trie_catalog = value.trie_catalog.with_artefacts_at(table, entries, as_of);
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(trie_catalog);
        *value = Arc::new(next);
    }
    pub fn remove_artefacts(&self, table: &TableRef, entries: Vec<(TrieKey, rtdb_format::log::proto::ArtefactRecord)>) {
        self.remove_artefacts_at(table, entries, None);
    }

    pub fn remove_artefacts_at(&self, table: &TableRef, entries: Vec<(TrieKey, rtdb_format::log::proto::ArtefactRecord)>,
        position: Option<ReplicaPosition>) {
        let mut value = self.value.write();
        let trie_catalog = value.trie_catalog.without_artefacts_at(table, entries, position);
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(trie_catalog);
        *value = Arc::new(next);
    }
    /// Applies a replicated table retirement (trie-cat.allium: RetireTable).
    pub fn retire_tables(&self, tables: impl IntoIterator<Item = TableRef>, as_of: Timestamp) {
        let mut value = self.value.write();
        let trie_catalog = value.trie_catalog.with_retired_tables(tables, as_of);
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(trie_catalog);
        *value = Arc::new(next);
    }
    pub fn delete_tries(&self, deletions: &BTreeMap<TableRef, BTreeSet<TrieKey>>) {
        let mut value = self.value.write();
        let mut trie_catalog = value.trie_catalog.as_ref().clone();
        for (table, keys) in deletions { trie_catalog = trie_catalog.without_tries(table, keys); }
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(trie_catalog);
        *value = Arc::new(next);
    }
    pub fn install_reset_primary(&self, catalog: TrieCatalog, target: TransactionKey) -> Result<()> {
        let mut value = self.value.write();
        if value.sealed.is_some()
            || value.table_catalog.block().and_then(BlockCatalog::latest_completed_tx) != Some(target)
            || value.live.latest_completed_tx() != Some(target) || value.live.block_row_count() != 0
            || value.trie_catalog.naming_epoch().checked_add(1) != Some(catalog.naming_epoch())
        {
            return Err(Anomaly::new(rtdb_types::AnomalyCategory::Conflict, "rtdb.compactor-reset/catalog-moved", "The replacement primary no longer covers the installed reset cut"));
        }
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(catalog);
        next.catalog_publication = CatalogPublication::Suspended;
        *self.published.lock() = None;
        *value = Arc::new(next);
        Ok(())
    }
    pub fn prepare_block(&self) -> Result<BlockPreparation> {
        let prepared = self.capture_block()?;
        prepared.metadata()?;
        Ok(prepared)
    }

    /// Captures the current live block and lets its producer prepare the table sketches.
    pub fn capture_block(&self) -> Result<BlockPreparation> {
        let captured = self.value();
        if captured.sealed.is_some() { return Err(invalid("A sealed block is awaiting adoption")); }
        Ok(BlockPreparation::capture(captured))
    }

    pub fn seal_block(&self) -> Result<BlockPreparation> {
        let mut value = self.value.write();
        if value.sealed.is_some() { return Err(invalid("A sealed block is awaiting adoption")); }
        let mut captured = value.as_ref().clone();
        captured.live_snapshot = None;
        let mut next = captured.clone();
        next.sealed = Some(Arc::clone(&captured.live));
        next.live = Arc::new(captured.live.next_block()?);
        *value = Arc::new(next);
        Ok(BlockPreparation::capture(Arc::new(captured)))
    }

    /// Installs the full catalog from an independently rewritten recovery block.
    pub fn adopt_rewritten_block(&self, prepared: BlockPreparation, block: BlockCatalog,
        table_blocks: &BTreeMap<TableRef, TableBlock>, as_of: Timestamp,
    ) -> Result<()> {
        let naming_epoch = block.naming_epoch();
        let durable = TrieCatalog::load(table_blocks, prepared.captured.trie_catalog.file_size_target(), as_of)?
            .with_naming_epoch(naming_epoch);
        let checkpoint_tries = Some(Arc::new(CheckpointTries::capture(&durable)));
        let tables = TableCatalog::load(Some(block.clone()), table_blocks)?.with_system_tables()?;
        let mut value = self.value.write();
        if value.sealed.is_some() || !Arc::ptr_eq(&value.live, &prepared.captured.live)
            || block.block_index() != value.live.block_index()
            || block.latest_completed_tx() != value.live.latest_completed_tx()
            || value.trie_catalog.naming_epoch().checked_add(1) != Some(naming_epoch)
        {
            return Err(invalid("The rewrite no longer covers the installed partition boundary"));
        }
        let live = value.live.next_block()?;
        *self.published.lock() = None;
        *value = Arc::new(PartitionValue { trie_catalog: Arc::new(durable), checkpoint_tries,
            table_catalog: Arc::new(tables), live: Arc::new(live), sealed: None, live_snapshot: None,
            catalog_publication: CatalogPublication::Untracked });
        Ok(())
    }

    /// Storage must publish the root and its table blocks before this atomic adoption.
    /// Collection protects the tries used to restore the recorded checkpoint.
    pub fn adopt_block(&self, prepared: BlockPreparation, block: BlockCatalog, table_blocks: &BTreeMap<TableRef, TableBlock>,
        tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp) -> Result<()> {
        self.install_checkpoint(prepared, block, table_blocks, tries, as_of, BlockAdoption::Active)
    }

    pub fn adopt_sealed_block(&self, prepared: BlockPreparation, block: BlockCatalog,
        table_blocks: &BTreeMap<TableRef, TableBlock>, tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp,
    ) -> Result<()> {
        self.install_checkpoint(prepared, block, table_blocks, tries, as_of, BlockAdoption::Sealed)
    }

    fn install_checkpoint(&self, prepared: BlockPreparation, block: BlockCatalog,
        table_blocks: &BTreeMap<TableRef, TableBlock>, tries: &BTreeMap<TableRef, Vec<CatalogTrie>>, as_of: Timestamp,
        adoption: BlockAdoption,
    ) -> Result<()> {
        let durable_tries = TrieCatalog::load(table_blocks, prepared.captured.trie_catalog.file_size_target(), as_of)?;
        let checkpoint_tries = Some(Arc::new(CheckpointTries::capture(&durable_tries)));
        let metadata = prepared.metadata()?;
        let mut value = self.value.write();
        let covered = match (adoption, &value.sealed) {
            (BlockAdoption::Active, None) => &value.live,
            (BlockAdoption::Sealed, Some(sealed)) => sealed,
            _ => return Err(invalid("Checkpoint adoption does not match the pending block generation")),
        };
        if !Arc::ptr_eq(covered, &prepared.captured.live) {
            return Err(invalid("Live data moved while the block was being prepared"));
        }
        if block.block_index() != covered.block_index() || block.latest_completed_tx() != covered.latest_completed_tx() {
            return Err(invalid("Durable block does not describe the prepared live boundary"));
        }
        let epoch = block.naming_epoch();
        if matches!(adoption, BlockAdoption::Sealed) {
            if epoch != value.trie_catalog.naming_epoch() || block.relation_oid_order() != value.table_catalog.relation_oid_order() {
                return Err(invalid("A sealed block cannot change the catalog naming epoch or relation OID order"));
            }
            let key = TrieKey::l0(covered.block_index())?;
            for (table, live) in covered.tables() {
                if live.row_count() == 0 { continue; }
                let stored = durable_tries.trie(table, &key);
                let announced = tries.get(table).into_iter().flatten().find(|entry| entry.key == key);
                if stored.zip(announced).is_none_or(|(stored, announced)| {
                    stored.data_file_size != announced.data_file_size
                        || stored.metadata_file_size != announced.metadata_file_size || stored.published_files != announced.published_files
                }) {
                    return Err(invalid("Block upload does not install the sealed table's recorded L0"));
                }
            }
        }
        let trie_catalog = if value.trie_catalog.naming_epoch() == epoch {
            let mut current = value.trie_catalog.as_ref().clone();
            for (table, tries) in tries { current = current.with_tries(table.clone(), tries.clone(), as_of)?; }
            current
        } else {
            // A reset checkpoint replaces the catalog, including for a node that
            // did not perform the reset or that is recovering an interrupted reset.
            durable_tries.with_naming_epoch(epoch)
        };
        let old_epoch = value.table_catalog.block().map_or(0, BlockCatalog::naming_epoch);
        let catalog_publication = match value.catalog_publication {
            CatalogPublication::Suspended if epoch > old_epoch && epoch == value.trie_catalog.naming_epoch() => CatalogPublication::Untracked,
            publication => publication,
        };
        let table_catalog = value.table_catalog.adopt(block, &metadata.tables)?;
        if !table_catalog.tables().keys().eq(table_blocks.keys()) {
            return Err(invalid("Table blocks do not match the adopted checkpoint registry"));
        }
        let live = match adoption {
            BlockAdoption::Active => Arc::new(value.live.next_block()?),
            BlockAdoption::Sealed => Arc::clone(&value.live),
        };
        *value = Arc::new(PartitionValue { trie_catalog: Arc::new(trie_catalog), checkpoint_tries,
            table_catalog: Arc::new(table_catalog), live, sealed: None, live_snapshot: None,
            catalog_publication });
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum BlockAdoption { Active, Sealed }

/// `catalog` with entries for `tables`, sharing it when every table already has one: a catalog is replaced rather than
/// changed, and its identity keys the memos built from it.
fn with_entries_for<'a>(catalog: &Arc<TableCatalog>, tables: impl Iterator<Item = &'a TableRef> + Clone) -> Result<Arc<TableCatalog>> {
    if tables.clone().all(|table| catalog.entry(table).is_some()) { return Ok(Arc::clone(catalog)); }
    catalog.with_entries_for(tables.cloned()).map(Arc::new)
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("rtdb.index/invalid-partition-transition", message.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_table_metadata_matches_serial_and_rejects_a_different_capture() {
        use rtdb_columnar::MemoryBudget;
        use rtdb_types::{Interval, StructFields, Value};

        let state = PartitionState::empty(TrieConfig::default()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(10) };
        let mut tx = crate::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
        tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL).unwrap();
        state.apply(&tx.stage().unwrap()).unwrap();
        let serial = state.prepare_block().unwrap();
        let prepared = state.capture_block().unwrap();
        prepared.retain_table_metadata([prepared.prepare_table_metadata(&table).unwrap().unwrap()]).unwrap();

        let serial = serial.table_blocks(&BTreeMap::new(), Timestamp(10)).unwrap();
        #[cfg(feature = "checkpoint-bench")]
        {
            let mut stages = Vec::new();
            let measured = prepared.table_blocks_with_stages(&BTreeMap::new(), Timestamp(10), |stage| stages.push(stage)).unwrap();
            assert_eq!(stages, [TableBlockStage::TrieOverlay, TableBlockStage::TableFold, TableBlockStage::BlockAssembly]);
            assert_eq!(measured[&table].encode(), serial[&table].encode());
        }
        let prepared = prepared.table_blocks(&BTreeMap::new(), Timestamp(10)).unwrap();
        assert_eq!(prepared[&table].encode(), serial[&table].encode());

        let original = state.capture_block().unwrap();
        let foreign = PartitionState::empty(TrieConfig::default()).unwrap();
        for other in [foreign.capture_block().unwrap(), foreign.prepare_block().unwrap()] {
            let metadata = original.prepare_table_metadata(&table).unwrap().unwrap();
            assert!(other.retain_table_metadata([metadata]).is_err());
        }
    }

    #[test]
    fn a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie() {
        let state = PartitionState::empty(TrieConfig::default()).unwrap();
        let reader = state.snapshot();
        let collection = state.trie_collection();
        assert!(Arc::ptr_eq(collection.current().trie_catalog(), reader.trie_catalog_ref()),
            "a collection selects from the current catalog alone");
        drop(collection);
        assert!(state.trie_collection().current().trie_catalog().tables().next().is_none());
    }

    #[test]
    fn a_write_that_no_longer_follows_the_live_index_is_refused_and_leaves_it_unchanged() {
        use rtdb_columnar::MemoryBudget;
        use rtdb_types::{Interval, StructFields, Value};
        let state = PartitionState::empty(TrieConfig::default()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(10) };
        let mut transaction = crate::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
        let document = StructFields::from([("_id".into(), Value::I64(1))]);
        transaction.put(table, document, Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
        let staged = transaction.stage().unwrap();
        state.apply(&staged).unwrap();
        let applied = state.value();
        let refused = state.apply(&staged).unwrap_err();
        assert_eq!(refused.code, "rtdb.index/invalid-live-index", "{refused:?}");
        assert!(Arc::ptr_eq(&state.value(), &applied), "a refused write installs nothing");
    }
}
