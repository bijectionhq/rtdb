use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use rtdb_columnar::object_keys::TrieKey;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, position::{TransactionKey, TxId}},
    rtdb_budget::position::{CatalogCheckpoint, ReplicaPosition},
    rtdb_keys::lineage::LineageKeys,
};

use rtdb_budget::position::CatalogCut;
use crate::head::HeadState;
use crate::snapshot::{Snapshot, CatalogPublication};
use crate::pages::BoundedCatalog;
use crate::inventory::{CatalogTrie, TrieCatalog, TrieState};
use crate::search::ServingSearch;
use crate::live::{FrozenLive, LiveIndex, StagedWrite};
use crate::meta::FoldMeta;
use crate::table_catalog::TableCatalog;
use rtdb_fold_core::erase_mask::LineageErasures;

mod read_selection;

/// One generation of a partition's head: the live index above the catalog's flushed cut, the scan views derived from the
/// catalog, and, once installed, the catalog root and fold metadata a `HeadState` decides against.
#[derive(Clone, Debug)]
pub struct PartitionValue {
    trie_catalog: Arc<TrieCatalog>,
    table_catalog: Arc<TableCatalog>,
    live: Arc<LiveIndex>,
    live_snapshot: Option<Arc<LiveIndex>>,
    catalog_publication: Option<CatalogPublication>,
    head: Option<Root>,
    lineage_keys: LineageKeys,
}

/// The catalog root and fold metadata a partition's reads decide against, with the lineage erasures they apply.
#[derive(Clone, Debug)]
struct Root {
    catalog: Arc<BoundedCatalog>,
    meta: Arc<FoldMeta>,
    erased: Arc<LineageErasures>,
}

impl Root {
    fn over(&self, snapshot: Snapshot) -> HeadState {
        HeadState { snapshot: snapshot.with_lineage_erasures(Arc::clone(&self.erased)), catalog: Arc::clone(&self.catalog), meta: Arc::clone(&self.meta) }
    }
}

impl PartitionValue {
    /// A partition over a catalog whose rows run through `flushed`, in a database of the lineage `lineage_keys` keys.
    pub fn loaded(trie_catalog: TrieCatalog, table_catalog: TableCatalog, flushed: Option<TransactionKey>, config: TrieConfig, lineage_keys: LineageKeys) -> Self {
        Self { trie_catalog: Arc::new(trie_catalog), table_catalog: Arc::new(table_catalog),
            live: Arc::new(LiveIndex::new(flushed, config)), live_snapshot: None, catalog_publication: None,
            head: None, lineage_keys }
    }

    /// A partition over the files `head` reads, with no live rows above them but those through `flushed`, whose reads
    /// decide against `head`'s root and fold metadata and apply its lineage erasures.
    pub fn at_head(head: &HeadState, flushed: Option<TransactionKey>, config: TrieConfig) -> Self {
        Self { trie_catalog: Arc::clone(head.snapshot.trie_catalog_ref()), table_catalog: Arc::clone(head.catalog.table_catalog()),
            live: Arc::new(LiveIndex::new(flushed, config)), live_snapshot: None, catalog_publication: None,
            head: Some(Root { catalog: Arc::clone(&head.catalog), meta: Arc::clone(&head.meta), erased: Arc::clone(head.snapshot.lineage_erasures()) }),
            lineage_keys: head.snapshot.lineage_keys().clone() }
    }
    pub fn trie_catalog(&self) -> &Arc<TrieCatalog> { &self.trie_catalog }
    pub fn table_catalog(&self) -> &Arc<TableCatalog> { &self.table_catalog }
    pub fn live(&self) -> &Arc<LiveIndex> { &self.live }
    pub fn live_row_count(&self) -> u64 { self.live.row_count() }
    pub fn live_batch_bytes(&self) -> u64 { self.live.live_batch_bytes() }
    pub fn snapshot(&self) -> Snapshot { self.snapshot_with_live(&self.live) }

    /// The head a writer decides against; refused until a catalog root is installed.
    pub fn head(&self) -> Result<HeadState> {
        Ok(self.root()?.over(self.snapshot()))
    }

    /// A read, through the read law, of `snapshot`, a capture of this partition, under the catalog root and fold
    /// metadata installed on it; refused until a root is installed, since a partition with none has no floor or
    /// definitions to read under.
    pub fn read(&self, snapshot: Snapshot) -> Result<crate::read::Read> {
        let root = self.root()?.over(snapshot);
        crate::read::read(&root, None, root.cut())
    }

    fn root(&self) -> Result<&Root> {
        self.head.as_ref().ok_or_else(|| invalid("No catalog root is installed on this partition"))
    }

    fn snapshot_with_live(&self, live: &Arc<LiveIndex>) -> Snapshot {
        Snapshot::new(Arc::clone(&self.trie_catalog), Arc::clone(&self.table_catalog), Arc::clone(live), self.lineage_keys.clone())
            .with_catalog_publication(self.catalog_publication)
    }
}

/// The catalog a collection cycle selects garbage from.
/// Readers register nothing: a trie superseded before the garbage-as-of horizon is eligible whatever catalog an
/// in-flight read captured, as in XTDB.
pub struct TrieCollection {
    current: Arc<PartitionValue>,
}

impl TrieCollection {
    pub fn current(&self) -> &PartitionValue { &self.current }

    pub fn eligible(&self, table: &TableRef, as_of: Timestamp) -> Vec<TrieKey> {
        self.current.trie_catalog().garbage_tries(table, as_of).into_iter()
            .map(|trie| trie.key.clone()).collect()
    }

    pub fn eligible_receipt_l0(&self, table: &TableRef, as_of: Timestamp) -> impl Iterator<Item = &TrieKey> {
        self.current.trie_catalog().iter_tries(table).filter(move |trie| {
            rtdb_format::transaction_metadata::stores_expiring_transaction_metadata(table) && trie.key.level() == 0
                && matches!(trie.state, TrieState::Garbage { as_of: time } if time <= as_of)
        }).map(|trie| &trie.key)
    }

    pub fn eligible_l0_artefacts(&self, table: &TableRef, as_of: Timestamp) -> impl Iterator<Item = &TrieKey> {
        self.current.trie_catalog().iter_tries(table).filter(move |trie| {
            trie.key.level() == 0 && matches!(trie.state, TrieState::Garbage { as_of: time } if time <= as_of)
                && !trie.artefacts.is_empty()
        }).map(|trie| &trie.key)
    }

    pub fn eligible_search_runs(&self, table: &TableRef, as_of: Timestamp) -> impl Iterator<Item = &rtdb_format::log::proto::SearchRun> {
        self.current.trie_catalog().retired_search_runs(table).filter_map(move |retired| {
            if retired.released() || retired.superseded_at() > as_of.0 { return None; }
            retired.run.as_ref()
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

    pub fn held_term_directories<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a rtdb_format::log::proto::TermDirectoryRoot> + 'a {
        self.current.trie_catalog().term_directories(table)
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
    write: StagedWrite,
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
    pub fn empty(config: TrieConfig, lineage_keys: LineageKeys) -> Result<Self> {
        Ok(Self::new(PartitionValue::loaded(TrieCatalog::default(), TableCatalog::default().with_system_tables()?, None, config, lineage_keys)))
    }
    pub fn value(&self) -> Arc<PartitionValue> { Arc::clone(&self.value.read()) }

    /// A read of `snapshot`, a capture of this partition, under its installed root: see [`PartitionValue::read`].
    pub fn read(&self, snapshot: Snapshot) -> Result<crate::read::Read> { self.value().read(snapshot) }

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
        if !matches!(value.catalog_publication, Some(current) if read_selection::catalog_matches_cut(current.cut, cut)) {
            return None;
        }
        let published = self.published.lock();
        Some(published.as_ref()?.snapshot())
    }

    /// Captures the physical catalog and its replica coordinate from one installation.
    pub fn current_published_snapshot(&self) -> Option<Snapshot> {
        let value = self.value.read();
        value.catalog_publication?;
        let published = self.published.lock();
        Some(published.as_ref()?.snapshot())
    }

    /// Publishes a prefix after the replica driver has finished installing it.
    /// A reset suspends publication until adoption of its new naming epoch.
    pub fn publish_catalog_cut(&self, cut: CatalogCut, checkpoint: CatalogCheckpoint) -> Result<()> {
        if checkpoint.boundary > cut.through {
            return Err(invalid("The catalog checkpoint is beyond its installed prefix"));
        }
        let mut value = self.value.write();
        if let Some(previous) = value.catalog_publication {
            if cut.storage_version != previous.cut.storage_version || cut.storage_epoch != previous.cut.storage_epoch
                || cut.replica_epoch != previous.cut.replica_epoch || cut.through < previous.cut.through
            {
                return Err(invalid("Installed catalog prefix changed history or moved backwards"));
            }
            if cut == previous.cut {
                if checkpoint.boundary != previous.checkpoint.boundary || checkpoint.root != previous.checkpoint.root {
                    return Err(invalid("The installed catalog prefix already names another checkpoint"));
                }
                return Ok(());
            }
        }
        let mut next = value.as_ref().clone();
        next.catalog_publication = Some(CatalogPublication { cut, checkpoint });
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
        let captured = self.value();
        let built = captured.live.apply(write).and_then(|mut live| {
            live.set_serving_search(None);
            Ok((live, register_tables(&captured.table_catalog, write)?))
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
        let mut live = value.live.apply(write)?;
        live.set_serving_search(None);
        let table_catalog = register_tables(&value.table_catalog, write)?;
        let mut next = value.as_ref().clone();
        next.live = Arc::new(live);
        next.table_catalog = table_catalog;
        *value = Arc::new(next);
        Ok(())
    }

    pub fn prepare_write(&self, write: &StagedWrite) -> Result<PreparedWrite> {
        let captured = self.value();
        let mut next = captured.as_ref().clone();
        next.live = Arc::new(captured.live.apply(write)?);
        next.table_catalog = register_tables(&captured.table_catalog, write)?;
        Ok(PreparedWrite { predecessor: Arc::clone(&captured.live), predecessor_catalog: Arc::clone(&captured.table_catalog), next, write: write.clone() })
    }

    pub fn install_write(&self, mut prepared: PreparedWrite, search: Option<ServingSearch>) -> Result<()> {
        let mut value = self.value.write();
        if !Arc::ptr_eq(&prepared.predecessor, &value.live) {
            return Err(invalid("Prepared search data no longer follows the live index"));
        }
        Arc::make_mut(&mut prepared.next.live).set_serving_search(search);
        let mut next = value.as_ref().clone();
        next.table_catalog = if Arc::ptr_eq(&prepared.predecessor_catalog, &value.table_catalog) {
            prepared.next.table_catalog
        } else {
            register_tables(&value.table_catalog, &prepared.write)?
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
            // A completed job can reach the replica log after a compactor reset.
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
    /// Installs the catalog root and fold metadata a writer decides against, with the scan views derived from them.
    pub fn install_head(&self, catalog: Arc<BoundedCatalog>, meta: Arc<FoldMeta>, trie_catalog: Arc<TrieCatalog>) {
        let mut value = self.value.write();
        let mut next = value.as_ref().clone();
        next.table_catalog = Arc::clone(catalog.table_catalog());
        next.trie_catalog = trie_catalog;
        next.head = Some(Root { catalog, meta, erased: LineageErasures::none() });
        *value = Arc::new(next);
    }

    /// Seals the live index at its head and freezes that cut for a flush; applies continue into a new segment.
    pub fn freeze(&self) -> Result<FrozenLive> {
        let mut value = self.value.write();
        let hi = value.live.latest_completed_tx().ok_or_else(|| invalid("An empty partition has no cut to flush"))?;
        let sealed = value.live.seal();
        let frozen = sealed.freeze(hi)?;
        let mut next = value.as_ref().clone();
        next.live = Arc::new(sealed);
        next.live_snapshot = None;
        *value = Arc::new(next);
        Ok(frozen)
    }

    /// Drops the live rows at or below `hi` once its flush publications have been applied to the catalog.
    pub fn absorb(&self, hi: TransactionKey) -> Result<()> {
        let mut value = self.value.write();
        let live = value.live.absorb(hi)?;
        let mut next = value.as_ref().clone();
        next.live = Arc::new(live);
        next.live_snapshot = None;
        *value = Arc::new(next);
        Ok(())
    }
}

/// `catalog` with entries for `tables`, sharing it when every table already has one: a catalog is replaced rather than
/// changed, and its identity keys the memos built from it.
fn register_tables(catalog: &Arc<TableCatalog>, write: &StagedWrite) -> Result<Arc<TableCatalog>> {
    if !write.registers_tables(catalog) { return Ok(Arc::clone(catalog)); }
    write.register_tables(catalog).map(Arc::new)
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("rtdb.index/invalid-partition-transition", message.to_string()) }

#[cfg(test)]
mod tests {

    #[test]
    fn a_retired_search_run_is_collected_after_the_horizon_whatever_a_reader_holds() {
        use rtdb_format::log::proto::{SearchRun, SearchRunChange};
        use rtdb_columnar::object_keys::TrieKey;
        use rtdb_value::{coord::Version, id::TableRef};


        fn run(id: u8, blocks: &[i64]) -> SearchRun {
            SearchRun { definition_ordinal: Some(16_390), encoding: Some("searchf16".into()), definition_version: Some(20),
                blocks: blocks.to_vec(), digest: Some(vec![id; 32]), file_size: Some(100), locator: Some(vec![1]),
                source_rows: Some(blocks.len() as i64), ..Default::default() }
        }

        let state = crate::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TrieKey::l0(Version(0)).unwrap();
        let source = CatalogTrie::notification(key.clone(), 1024, None).unwrap();
        state.add_tries(&BTreeMap::from([(table.clone(), vec![source])]), Timestamp(1)).unwrap();
        let notify = |run, replaces| SearchRunChange { run: Some(run), replaces, ..Default::default() }.to_artefact().unwrap();
        state.add_artefacts_at(&table, vec![(key.clone(), notify(run(1, &[0]), Vec::new()))], Timestamp(2));
        let reader = state.snapshot();
        state.add_artefacts_at(&table, vec![(key, notify(run(2, &[0]), vec![vec![1; 32]]))], Timestamp(3));
        assert_eq!(reader.trie_catalog().search_runs(&table).next(), Some(&run(1, &[0])));
        assert_eq!(state.trie_collection().eligible_search_runs(&table, Timestamp(2)).count(), 0,
            "a run superseded after the garbage-as-of horizon is kept");
        assert_eq!(state.trie_collection().eligible_search_runs(&table, Timestamp(4)).count(), 1,
            "an open reader of the older catalog does not hold the run past the horizon");
        drop(reader);
    }

    use rtdb_store::ObjectStore as _;
    use super::*;

    #[test]
    fn a_capture_reads_through_the_read_law_under_the_installed_root() {
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_unit_store::{ObjectStore};
        let flushed = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1_000) };
        let state = PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), TableCatalog::default().with_system_tables().unwrap(),
            Some(flushed), TrieConfig::default(), rtdb_testkit::keys::lineage_keys()));
        assert!(state.read(state.snapshot()).is_err(), "a partition with no installed root has no floor to read under");

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut fold = crate::pages::FoldImage::default();
        fold.fold_publish(Timestamp(1_000), std::time::Duration::from_micros(500), None);
        let catalog = BoundedCatalog::empty(
            rtdb_budget::kernel::DatabaseId([7; 32]), state.value().table_catalog().as_ref().clone(), store.clone(),
            rtdb_testkit::keys::lineage_keys().object_names().clone(), crate::pages::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        ).with_fold(fold);
        let meta = FoldMeta::new([7; 16])
            .advance(rtdb_log::applied_cut::Cut { basis: rtdb_value::position::WireBasis::new([7; 16], 1), system_time: Timestamp(1_000) }).unwrap();
        state.install_head(Arc::new(catalog), Arc::new(meta), Arc::clone(state.value().trie_catalog()));
        let read = state.read(state.snapshot()).unwrap();
        assert_eq!(read.clone().with_system_time_cap(Some(Timestamp(499))).unwrap_err().code, rtdb_value::error::HISTORY_WINDOW,
            "SQL `SNAPSHOT_TIME` below the floor is refused on the classic path too");
        assert_eq!(read.clone().with_system_time_cap(Some(Timestamp(1_001))).unwrap_err().code, "rtdb.index/future-read-basis");
        read.with_system_time_cap(Some(Timestamp(500))).unwrap();
    }

    #[test]
    fn the_published_snapshot_keeps_its_published_checkpoint() {
        use rtdb_budget::position::{StorageEpoch, StorageVersion};

        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let cut = CatalogCut {
            storage_version: StorageVersion(1), storage_epoch: StorageEpoch(0),
            replica_epoch: StorageEpoch(0), through: ReplicaPosition(5),
        };
        let root = CatalogCheckpoint { boundary: ReplicaPosition(3), root: [1; 32] };
        let next = CatalogCheckpoint { boundary: ReplicaPosition(7), root: [2; 32] };
        assert!(state.publish_catalog_cut(cut, next).is_err());
        assert!(state.current_published_snapshot().is_none());

        state.publish_catalog_cut(cut, root).unwrap();
        let held = state.published_snapshot(cut).unwrap();
        let later = CatalogCut { through: ReplicaPosition(8), ..cut };
        state.publish_catalog_cut(later, next).unwrap();

        let held_checkpoint = held.catalog_checkpoint().unwrap();
        assert_eq!(held_checkpoint.boundary, root.boundary);
        assert_eq!(held_checkpoint.root, root.root);
        assert_eq!(held.catalog_cut(), Some(cut));
        let current = state.current_published_snapshot().unwrap();
        assert_eq!(current.catalog_checkpoint().unwrap().root, next.root);
        assert_eq!(current.catalog_cut(), Some(later));
    }

    #[test]
    fn a_frozen_cut_is_absorbed_while_later_writes_stay_live() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_value::{time::Interval, ordered::StructFields, value::Value};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let write = |id: i64| {
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(10 + id) };
            let mut tx = crate::live::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
            tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(id))]), Interval::ALL).unwrap();
            state.apply(&tx.stage().unwrap()).unwrap();
        };
        write(0);
        let frozen = state.freeze().unwrap();
        write(1);
        state.absorb(frozen.hi()).unwrap();
        assert_eq!(state.value().live_row_count(), 1);
        assert_eq!(state.snapshot().segments(&table).len(), 1);
    }

    #[test]
    fn a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie() {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let reader = state.snapshot();
        let collection = state.trie_collection();
        assert!(Arc::ptr_eq(collection.current().trie_catalog(), reader.trie_catalog_ref()),
            "a collection selects from the current catalog alone");
        drop(collection);
        assert!(state.trie_collection().current().trie_catalog().tables().next().is_none());
    }

    #[test]
    fn definitions_resolved_concurrently_take_distinct_ordinals_in_commit_order() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_value::{id::EntityId, time::Interval, ordered::StructFields, value::Value};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let definitions = TableRef::new("xt", "search_indexes");
        let row = |name: &str, version: i64| StructFields::from([
            ("_id".into(), Value::Utf8(name.into())), ("version".into(), Value::I64(version)),
        ]);
        let key = |name: &str, version: i64| crate::table_catalog::DefinitionKey { scope: "xt".into(), id: name.into(), version };
        let mut staged: Vec<Arc<crate::live::StagedWrite>> = Vec::new();
        for (id, change) in [(0, Some("body")), (1, Some("title")), (2, None), (3, Some("body"))] {
            let base = state.resolving_snapshot(&staged).unwrap();
            let mut tx = crate::live::TransactionBuffer::new(base, TransactionKey { tx_id: TxId(id), system_time: Timestamp(10 + id) },
                MemoryBudget::new(1 << 24)).unwrap();
            match change {
                Some(name) => tx.put(definitions.clone(), row(name, id), Interval::ALL).unwrap(),
                None => tx.delete(definitions.clone(), &EntityId::String("body".into()), Interval::ALL).unwrap(),
            }
            staged.push(Arc::new(tx.stage().unwrap()));
        }
        for write in &staged { state.apply(write).unwrap(); }
        let catalog = state.value().snapshot().table_catalog().clone();
        let ordinal = |name, version| catalog.definition_ordinal(&key(name, version)).unwrap();
        let given = [ordinal("body", 0), ordinal("title", 1), ordinal("body", 3)];
        assert!(given.windows(2).all(|pair| pair[0] < pair[1]), "writes resolved against one base take ordinals in commit order: {given:?}");
        assert!(catalog.next_oid().unwrap() > given[2]);
        assert!(catalog.entries().all(|entry| !given.contains(&entry.oid)), "no table takes a definition's ordinal");
        assert_eq!(catalog.definition_of(given[2]), Some(&key("body", 3)), "the recreated index takes a fresh ordinal");
    }

    #[test]
    fn a_definition_row_that_sets_its_own_ordinal_is_refused() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_value::{error::AnomalyCategory, time::Interval, ordered::StructFields, value::Value};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(10) };
        for table in [TableRef::new("xt", "search_indexes"), TableRef::new("xt", "vector_indexes")] {
            let mut tx = crate::live::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
            tx.put(table, StructFields::from([
                ("_id".into(), Value::Utf8("body".into())), ("version".into(), Value::I64(0)),
                (crate::live::DEFINITION_ORDINAL.into(), Value::I64(16_384)),
            ]), Interval::ALL).unwrap();
            let refused = tx.stage().unwrap_err();
            assert_eq!((refused.code.as_str(), refused.category), ("rtdb.index/definition-ordinal", AnomalyCategory::Incorrect), "{refused:?}");
        }
    }

    #[test]
    fn a_write_that_no_longer_follows_the_live_index_is_refused_and_leaves_it_unchanged() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_value::{time::Interval, ordered::StructFields, value::Value};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(10) };
        let mut transaction = crate::live::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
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

#[cfg(test)]
#[test]
fn column_types_are_joined_again_under_another_table_catalog() {
    use crate::table_catalog::TableCatalog;
    use crate::inventory::TrieCatalog;
    use rtdb_value::ordered::StructFields;

    let state = crate::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
    let key = TransactionKey { tx_id: rtdb_value::position::TxId(0), system_time: Timestamp(10) };
    let mut transaction = crate::live::TransactionBuffer::new(state.value().snapshot(), key, rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
    let table = TableRef::new("public", "docs");
    transaction.put(table.clone(), StructFields::from([("_id".into(), rtdb_value::value::Value::I64(1)), ("v".into(), rtdb_value::value::Value::I64(2))]), rtdb_value::time::Interval::default()).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    let applied = state.value().snapshot();
    let types = applied.column_types(&table);
    assert_eq!(types, applied.column_types_for(&table, applied.column_names(&table)));
    assert!(types.get("v").is_some());
    let other = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), Arc::clone(applied.live_ref()), rtdb_testkit::keys::lineage_keys());
    assert_eq!(other.column_types(&table), other.column_types_for(&table, other.column_names(&table)));
}
