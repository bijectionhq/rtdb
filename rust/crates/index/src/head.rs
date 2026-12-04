use std::{collections::BTreeSet, sync::Arc};

use rtdb_storage::ObjectStore;
use rtdb_trie::TrieConfig;
use rtdb_types::{Anomaly, LineageKeys, Result, TableRef, Timestamp, TransactionKey, TxId, kernel::{DatabaseId, ObjectRef, Pos}, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use crate::{
    CatalogTrie, LiveIndex, Snapshot, TableCatalog, TrieCatalog,
    catalog::{BoundedCatalog, CatalogEvent, CatalogRefusal, pages::read::PageCache, TableTries},
    fold_meta::{FoldMeta, FoldMetaLimits, RestoreRecord},
};

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub basis: Basis,
    pub system_time: Timestamp,
}

/// Everything a writer decides against at its head: the live index over the current catalog, the catalog itself and the
/// bounded non-row metadata.
///
/// The snapshot's file view holds only the tables whose catalog leaves are resident: a read or decision first calls
/// [`HeadState::make_resident`] for the tables it touches, so writer memory stays bounded by the page cache.
#[derive(Clone, Debug)]
pub struct HeadState {
    pub snapshot: Snapshot,
    pub catalog: Arc<BoundedCatalog>,
    pub meta: Arc<FoldMeta>,
}

#[derive(Debug)]
pub enum CatalogApplyOutcome {
    Applied(HeadState),
    Unchanged(CatalogRefusal),
}

impl HeadState {
    /// The head of a database no flush has published yet: a catalog named under `database id` and an empty live index.
    /// Its registry holds the batch-time table alone, which a flush publishes though no transaction writes it.
    pub fn empty(
        database_id: DatabaseId, meta: FoldMeta, store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>, config: TrieConfig, lineage_keys: LineageKeys,
    ) -> Self {
        let registry = TableCatalog::default().with_entries_for([rtdb_temporal::time_map::batches_table()])
            .expect("the batch-time table is a supported name");
        let catalog = BoundedCatalog::empty(database_id, registry, store, lineage_keys.object_names().clone(), cache);
        let snapshot = Snapshot::new(Arc::default(), Arc::clone(catalog.table_catalog()), Arc::new(LiveIndex::new(None, config)), lineage_keys);
        Self { snapshot, catalog: Arc::new(catalog), meta: Arc::new(meta) }
    }

    /// The head over `catalog` and `live`, whose file view holds every table whose leaves are resident now: those
    /// changed since install and those in the page cache.
    pub fn from_parts(catalog: BoundedCatalog, meta: Arc<FoldMeta>, live: LiveIndex, lineage_keys: LineageKeys) -> Result<Self> {
        let mut view = TrieCatalog::default().with_cataloged_retirements(catalog.retired_tables());
        for table in catalog.tables() {
            if catalog.retirement(table).is_some() { continue; }
            if let Some(tries) = catalog.resident_tries(table) {
                view = view.with_live_tries(table.clone(), scan_tries(&tries, &meta)?, meta.head().system_time)?;
            }
        }
        let snapshot = Snapshot::new(Arc::new(view), Arc::clone(catalog.table_catalog()), Arc::new(live), lineage_keys);
        Ok(Self { snapshot, catalog: Arc::new(catalog), meta })
    }

    /// The head of a published image: the catalog installed from `root`, the fold metadata its top page records, and `live`.
    pub async fn install(root: ObjectRef, store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>, live: LiveIndex, lineage_keys: LineageKeys) -> Result<Self> {
        let catalog = BoundedCatalog::install(root, store, lineage_keys.object_names().clone(), cache).await?;
        let meta = catalog.fold_meta()?
            .ok_or_else(|| Anomaly::fault("rtdb.index/head-install", "The catalog root records no fold metadata"))?;
        Self::from_parts(catalog, Arc::new(meta), live, lineage_keys)
    }

    /// This head with its live index sealed, so the rows applied so far can be frozen for a flush cut while later
    /// applies go to a new segment.
    pub fn seal_live(&self) -> Self {
        let live = Arc::new(self.live().seal());
        let snapshot = Snapshot::new(Arc::clone(self.snapshot.trie_catalog_ref()), Arc::clone(self.snapshot.shared_table_catalog()), live, self.snapshot.lineage_keys().clone())
            .with_lineage_erasures(Arc::clone(self.snapshot.lineage_erasures()));
        Self { snapshot, ..self.clone() }
    }

    /// This head reading under `erased`, the erases of its lineage chain as of the caller's latest ledger read.
    pub fn with_lineage_erasures(&self, erased: Arc<crate::LineageErasures>) -> Self {
        Self { snapshot: self.snapshot.clone().with_lineage_erasures(erased), ..self.clone() }
    }

    /// This head, whose reads ask `remask` once for what a missing key's explanation may have missed.
    pub fn with_remask(&self, remask: Arc<dyn crate::lineage_erasures::Remask>) -> Self {
        Self { snapshot: self.snapshot.clone().with_remask(remask), ..self.clone() }
    }

    /// This head reading its files through `successors` for the reading database.
    pub fn following(&self, successors: Arc<dyn crate::catalog::Successors>) -> Self {
        Self { catalog: Arc::new(self.catalog.with_successors(successors)), ..self.clone() }
    }

    /// This head following the successors `previous` follows, where its own catalog, rebuilt from an image, follows
    /// none: a head that replaces a reader's keeps that reader's view of what an erase replaced.
    pub fn keeping_successors_of(self, previous: &HeadState) -> Self {
        if !self.catalog.successors().none_apply() { return self; }
        self.following(Arc::clone(previous.catalog.successors()))
    }

    /// This head taking from `root`, which the `RootPublish` it is about to fold names, each sketch page it does not hold
    /// as stored: see [`BoundedCatalog::with_adopted_sketches`].
    pub async fn with_adopted_sketches(&self, root: rtdb_types::kernel::ObjectRef) -> Result<Self> {
        if !self.catalog.adopts_sketches() { return Ok(self.clone()); }
        Ok(self.with_statistics_of(self.catalog.with_adopted_sketches(root).await?))
    }

    /// This head with the sketches of each table whose page it cannot encode cleared: what a root cut with no record
    /// appended holds, since no `SketchesDropped` can precede it.
    pub fn without_pending_sketches(&self) -> Self {
        if !self.catalog.sketches_pending() { return self.clone(); }
        self.with_statistics_of(self.catalog.without_pending_sketches())
    }

    /// This head over `catalog`, which differs from its own only in the statistics planning reads.
    fn with_statistics_of(&self, catalog: BoundedCatalog) -> Self {
        let snapshot = Snapshot::new(Arc::clone(self.snapshot.trie_catalog_ref()), Arc::clone(catalog.table_catalog()),
            Arc::clone(self.snapshot.live_ref()), self.snapshot.lineage_keys().clone())
            .with_lineage_erasures(Arc::clone(self.snapshot.lineage_erasures()));
        Self { snapshot, catalog: Arc::new(catalog), meta: Arc::clone(&self.meta) }
    }

    /// This head with `limits` on its fold metadata's maps: they are not part of the image, so an installed head starts
    /// with the defaults.
    pub fn with_limits(&self, limits: FoldMetaLimits) -> Self {
        Self { meta: Arc::new(self.meta.as_ref().clone().with_limits(limits)), ..self.clone() }
    }

    /// The catalog image a flush writes and publishes: the folded catalog recording this head's fold metadata.
    pub fn image(&self) -> Result<BoundedCatalog> { self.catalog.with_fold_meta(&self.meta) }

    pub fn cut(&self) -> Cut { self.meta.head() }

    pub fn live(&self) -> &LiveIndex { self.snapshot.live() }

    /// Loads the leaves of `tables` through the page cache and puts their files in the snapshot's view.
    /// The view keeps the other tables only while their leaves stay resident, so it never outgrows the cache.
    /// Those of `tables` whose files the catalog holds and this head's view does not read yet.
    pub fn unresident<'a>(&self, tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<TableRef> {
        tables.into_iter()
            .filter(|table| self.catalog.flushed(table).is_some() && self.catalog.retirement(table).is_none()
                && !self.snapshot.trie_catalog().holds(table))
            .cloned().collect()
    }

    pub async fn make_resident(&self, tables: &[TableRef]) -> Result<HeadState> {
        let mut loaded = Vec::with_capacity(tables.len());
        for table in tables {
            if self.catalog.retirement(table).is_none() {
                loaded.push(self.catalog.tries(table).await?);
            }
        }
        let requested: BTreeSet<&TableRef> = tables.iter().collect();
        let mut view = self.snapshot.trie_catalog().retaining(|table| {
            requested.contains(&table) || self.catalog.is_resident(table) || self.catalog.retirement(table).is_some()
        });
        for tries in &loaded {
            view = view.with_live_tries(tries.table().clone(), scan_tries(tries, &self.meta)?, self.cut().system_time)?;
        }
        let snapshot = self.snapshot.clone().with_trie_catalog(Arc::new(view));
        Ok(Self { snapshot, catalog: Arc::clone(&self.catalog), meta: Arc::clone(&self.meta) })
    }

    /// This head with what [`HeadState::step`] reads to fold `event` resident: the leaves of its
    /// [`HeadState::touched_tables`], and the column sketches of an erase-absorbing publication's outputs.
    pub async fn make_event_resident(&self, event: &CatalogEvent) -> Result<HeadState> {
        let resident = self.make_resident(&self.touched_tables(event)).await?;
        let catalog = resident.catalog.with_absorbed_sketches(event).await?;
        Ok(Self { catalog: Arc::new(catalog), ..resident })
    }

    /// This head restored in place by `restore`: the fold rolled back, every file admitted before its record read
    /// under its cap, and the catalog advanced to the record, so a job planned on the next root is not taken for one
    /// planned before the restore. The head's live index must be empty, every row flushed into the files the cap reaches.
    pub fn restored(&self, restore: RestoreRecord) -> Result<Self> {
        if self.live().row_count() != 0 {
            return Err(Anomaly::incorrect("rtdb/restore-unflushed", "A restore folds only over a head with every row flushed"));
        }
        let catalog = Arc::new(self.catalog.step(Pos(restore.at), &CatalogEvent::Advance)
            .map_err(|CatalogRefusal(decision)| Anomaly::fault("rtdb/restore-catalog",
                format!("The catalog refused to advance to a restore: {decision:?}")))?);
        let meta = Arc::new(self.meta.restored(restore)?);
        let mut view = TrieCatalog::default().with_cataloged_retirements(self.catalog.retired_tables());
        for table in self.catalog.tables() {
            if self.catalog.retirement(table).is_some() { continue; }
            if let Some(tries) = self.catalog.resident_tries(table) {
                view = view.with_live_tries(table.clone(), scan_tries(&tries, &meta)?, meta.head().system_time)?;
            }
        }
        let snapshot = self.snapshot.clone().with_trie_catalog(Arc::new(view));
        Ok(Self { snapshot, catalog, meta })
    }

    /// The tables whose leaves `step` needs resident to fold `event`.
    pub fn touched_tables(&self, event: &CatalogEvent) -> Vec<TableRef> {
        match event {
            CatalogEvent::Publish(record) =>
                self.snapshot.table_catalog().table_of(record.publication().table_oid).cloned().into_iter().collect(),
            CatalogEvent::RetireTables(batch) => batch.tables().iter().filter(|table| self.catalog.retirement(table).is_none()).cloned().collect(),
            CatalogEvent::Removed(_) => self.catalog.tables().cloned().collect(),
            CatalogEvent::BatchTouch { .. } | CatalogEvent::Erase(_) | CatalogEvent::Floor(_) | CatalogEvent::TableFloor { .. }
            | CatalogEvent::Advance | CatalogEvent::DropSketches(_) | CatalogEvent::Revoke(_) => Vec::new(),
        }
    }

    /// Applies an ordered catalog event with its authenticated leaves loaded on demand.
    pub async fn apply_catalog_event(&self, at: Pos, event: &CatalogEvent) -> Result<CatalogApplyOutcome> {
        match self.with_staged_allocations()?.step_loaded(at, event).await? {
            Ok(catalog) => self.with_catalog_event(catalog, event).map(CatalogApplyOutcome::Applied),
            Err(refusal) => Ok(CatalogApplyOutcome::Unchanged(refusal)),
        }
    }

    /// Folds one catalog event at `at`, which [`HeadState::make_event_resident`] must have made resident.
    ///
    /// A publication with a tail moves the rows of `(lo, hi]` into files. The live index absorbs them only once every
    /// table holding live rows at or below `hi` has published that tail: a flush cut appends one `Publish` per table,
    /// and absorbing on the first would hide the other tables' rows until theirs is folded.
    /// Live positions are log positions, so `hi` is the transaction the cut ends at.
    pub fn step(&self, at: Pos, event: &CatalogEvent) -> Result<HeadState> {
        let catalog = self.with_staged_allocations()?.step(at, event)
            .map_err(|refusal| Anomaly::fault("rtdb.index/head-step", format!("The catalog refused an event: {:?}", refusal.0)))?;
        self.with_catalog_event(catalog, event)
    }

    /// The catalog with the oids this head's staged transactions allocated, which the database's one allocator gave in
    /// transaction order: what a flush names its tables' oids from.
    pub fn with_staged_allocations(&self) -> Result<BoundedCatalog> {
        self.catalog.with_allocations_of(self.snapshot.table_catalog())
    }

    /// `catalog` with the statistics of the rows a flush's `Publish` of `table` moved out of the live index folded into
    /// its stats page: the row count, the column types and the column sketches under the lineage's stats seed.
    /// Writer and follower fold the same frozen rows, so their stats pages agree.
    fn with_tail_statistics(&self, catalog: BoundedCatalog, table: &TableRef, lo: Pos, hi: Pos) -> Result<BoundedCatalog> {
        let tx = |at: Pos| i64::try_from(at.0).map(TxId)
            .map_err(|_| Anomaly::fault("rtdb.index/head-step", "A publication tail exceeds the transaction id range"));
        let tail = self.live().tail_tables(table, tx(lo)?, tx(hi)?);
        if tail.is_empty() { return Ok(catalog); }
        let seed = self.snapshot.lineage_keys().stats_seed();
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
        if self.meta.custody().revoked_positions().any(|(_, revoked)| revoked > lo) { delta.hlls.clear(); }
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
        let before = self.snapshot.trie_catalog_ref();
        let published = match event {
            CatalogEvent::Publish(record) => Some(catalog.published_table(record).map_err(|refusal|
                Anomaly::fault("rtdb.index/head-step", format!("The catalog folded a publication it cannot resolve: {:?}", refusal.0)))?.clone()),
            _ => None,
        };
        let view = match (event, &published) {
            (CatalogEvent::Publish(_), Some(table)) => match catalog.resident_tries(table) {
                Some(tries) => Arc::new(before.with_live_tries(table.clone(), scan_tries(&tries, &self.meta)?, self.cut().system_time)?),
                // A reader that follows successors drops the table from the view; its next read loads it through
                // `make_resident`, which follows them.
                None => Arc::new(before.retaining(|resident| resident != table)),
            }
            (CatalogEvent::RetireTables(batch), _) => {
                let retirements = batch.tables().iter().filter_map(|table| Some((table, catalog.retirement(table)?.as_of)));
                Arc::new(before.with_cataloged_retirements(retirements))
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
            CatalogEvent::Revoke(revocation) => {
                let registry = catalog.table_catalog();
                let reached: Vec<TableRef> = catalog.custody_tables(revocation.group())
                    .filter(|table| registry.metadata(table).is_some()).cloned().collect();
                if reached.is_empty() { catalog } else {
                    let registry = reached.iter().fold(registry.as_ref().clone(), |registry, table| registry.without_sketches(table));
                    catalog.with_table_catalog(Arc::new(registry))
                }
            }
            CatalogEvent::DropSketches(tables) => {
                let mut registry = catalog.table_catalog().as_ref().clone();
                for dropped in tables {
                    let table = registry.table_of(dropped.oid).cloned().ok_or_else(|| Anomaly::fault("rtdb.index/head-step",
                        format!("A sketch drop names the unregistered table oid {}", dropped.oid)))?;
                    registry = registry.with_sketches_dropped(&table, catalog.at(), Timestamp(dropped.through));
                }
                if registry == **catalog.table_catalog() { catalog } else { catalog.with_table_catalog(Arc::new(registry)) }
            }
            _ => catalog,
        };
        let catalog = match (event, &published) {
            (CatalogEvent::Publish(record), Some(table)) if record.publication().absorbs_erase.is_some() => {
                let absorbed = catalog.absorbed_sketches(record).ok_or_else(|| Anomaly::fault("rtdb.index/head-step",
                    "An erase-absorbing publication was folded before its outputs' column sketches were read"))?;
                let registry = catalog.table_catalog().with_sketches_joined(table, absorbed.sketches())?;
                if registry == **catalog.table_catalog() { catalog } else { catalog.with_table_catalog(Arc::new(registry)) }
            }
            _ => catalog,
        }.without_absorbed_sketches();
        let live = absorbed.map_or_else(|| Arc::clone(self.snapshot.live_ref()), Arc::new);
        let snapshot = Snapshot::new(view, Arc::clone(catalog.table_catalog()), live, self.snapshot.lineage_keys().clone())
            .with_lineage_erasures(Arc::clone(self.snapshot.lineage_erasures()));
        Ok(Self { snapshot, catalog: Arc::new(catalog), meta: Arc::clone(&self.meta) })
    }
}

/// The live index without the rows at or below `hi`, once every table holding such rows has published them.
fn absorbed(live: &LiveIndex, catalog: &BoundedCatalog, hi: Pos) -> Result<Option<LiveIndex>> {
    let tx_id = i64::try_from(hi.0).map(TxId)
        .map_err(|_| Anomaly::fault("rtdb.index/head-step", "A publication tail exceeds the transaction id range"))?;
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
fn scan_tries(tries: &TableTries, meta: &FoldMeta) -> Result<Vec<CatalogTrie>> {
    tries.descriptors().iter().zip(tries.firsts()).zip(tries.capped_at())
        .map(|((descriptor, first), capped_at)| {
            Ok(CatalogTrie::published(descriptor)?.with_first(*first).with_fork_cap(meta.lineage().inherited_cap(*capped_at)))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use rtdb_storage::ObjectRead;
    use std::collections::BTreeMap;

    use rtdb_columnar::MemoryBudget;
    use rtdb_format::{PublishRecord, data::{StoredEvent, StoredOperation}, envelope::chained::DropTableBatch, keys::TrieKey, log::proto::publication};
    use rtdb_storage::MemoryStore;
    use rtdb_types::{
        EntityId, Interval, LogicalType, ScalarType, StructFields, Value,
        kernel::{Pos, ObjectName, ObjectRef, Publication},
    };

    use super::*;
    use crate::{IndexBatch, StagedWrite, TableWrite};

    fn docs() -> TableRef { TableRef::new("public", "docs") }
    fn other() -> TableRef { TableRef::new("public", "other") }
    fn registry() -> TableCatalog {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        empty(&store).catalog.table_catalog().with_entries_for([docs(), other()]).unwrap()
    }

    fn event(table: &TableRef, id: i64) -> StoredEvent {
        StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: LineageKeys::for_tests().table(table).of(&EntityId::Integer(id)),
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
        let output = ObjectRef { name: ObjectName { database_id: DatabaseId([9; 32]), seq }, digest: [seq as u8; 32] };
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject { sealed: None, name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
            metadata: Some(publication::PhysicalObject { sealed: None,
                name: Some(ObjectName { seq: seq + 100, ..output.name }.into()),
                sha256: Some(vec![1; 32]),
                length: Some(32),
                version: None,
            }),
            trie_key: Some(TrieKey::l0(Pos(hi)).unwrap().to_string()),
            ..Default::default()
        };
        let publication = Publication { table_oid: registry().entry(&table).unwrap().oid, base: Pos(0), inputs: vec![], tail: Some((Pos(0), Pos(hi))), outputs: vec![output],
            drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap())
    }

    fn empty(store: &Arc<dyn ObjectStore>) -> HeadState { empty_with(store, PageCache::new(MemoryBudget::new(1 << 20))) }

    fn empty_with(store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>) -> HeadState {
        HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), store, cache, TrieConfig::default(), LineageKeys::for_tests())
    }

    fn flushed_head(store: &Arc<dyn ObjectStore>) -> (HeadState, HeadState) {
        let memory = MemoryBudget::new(1 << 24);
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
        let empty = empty(store);
        let registered = empty.catalog.with_allocations_of(&registry()).unwrap();
        let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, LineageKeys::for_tests()).unwrap();
        let first = head.step(Pos(3), &flush(docs(), 2, 10)).unwrap();
        (first.clone(), first.step(Pos(4), &flush(other(), 2, 11)).unwrap())
    }

    #[test]
    fn a_flush_is_visible_to_scans_and_absorbed_once_every_table_has_published_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (first, both) = flushed_head(&store);
        assert_eq!(first.snapshot.trie_entries(&docs()).len(), 1);
        assert_eq!(first.live().row_count(), 2, "the other table's rows stay live until its own Publish is folded");
        assert_eq!(both.snapshot.trie_entries(&docs()).len(), 1);
        assert_eq!(both.snapshot.trie_entries(&other()).len(), 1);
        assert_eq!(both.live().row_count(), 0);
        assert_eq!(both.live().flushed().map(|key| key.tx_id), Some(TxId(2)));
    }

    #[test]
    fn restore_requires_flushed_rows_and_caps_each_resident_table() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (mut first, mut both) = flushed_head(&store);
        let head = Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(2) };
        let meta = Arc::new(both.meta.advance(head).unwrap());
        first.meta = Arc::clone(&meta);
        both.meta = meta;
        let restore = RestoreRecord { position: 1, cap: Timestamp(1), at: 5, through: 4, root: [9; 32], kept: None };

        assert_eq!(first.restored(restore.clone()).unwrap_err().code, "rtdb/restore-unflushed");

        let restored = both.restored(restore).unwrap();
        assert_eq!(restored.catalog.at(), Pos(5));
        let indexes = restored.snapshot.trie_catalog().restoring_indexes();
        for table in [docs(), other()] {
            assert_eq!(indexes.table(&table), 1);
            assert_eq!(restored.snapshot.trie_entries(&table)[0].fork_cap, Some(Timestamp(1)));
        }
    }

    #[test]
    fn a_scanned_file_carries_its_first_position_so_a_change_feed_skips_files_ending_before_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (first, _) = flushed_head(&store);
        let [trie] = first.snapshot.trie_entries(&docs())[..] else { panic!("one flushed file") };
        assert_eq!(trie.first, Some(Pos(1)), "the file holds the rows of its tail, (0, 2]");
        assert_eq!(first.snapshot.trie_entries_covering(&docs(), Pos(0), Pos(2)).len(), 1);
        assert!(first.snapshot.trie_entries_covering(&docs(), Pos(2), Pos(9)).is_empty(), "the file ends at the feed's start");
        assert!(first.snapshot.trie_entries_covering(&docs(), Pos(1), Pos(1)).is_empty());
        let later = (*trie).clone().with_first(Pos(2));
        assert!(!later.covers(Pos(0), Pos(1)));
        assert!(later.covers(Pos(0), Pos(2)));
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
        head.snapshot.trie_entries(&docs()).iter().any(|trie| match &trie.objects {
            crate::TrieObjects::Published { data, metadata, .. } => metadata.name != data.name,
            crate::TrieObjects::Keyed => true,
        })
    }

    #[tokio::test]
    async fn a_view_after_a_publish_step_never_reads_a_file_past_its_successors() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 24);
        let live = put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory).seal();
        let empty = empty(&store);
        let catalog = empty.catalog.with_allocations_of(&registry()).unwrap().with_successors(Arc::new(Followed));
        let head = HeadState::from_parts(catalog, Arc::clone(&empty.meta), live, LineageKeys::for_tests()).unwrap();
        let stepped = head.step(Pos(3), &flush(docs(), 1, 10)).unwrap();
        assert!(!reads_unfollowed(&stepped), "the step does not put the unfollowed file in the view");
        let restored = HeadState::from_parts((*stepped.catalog).clone(), Arc::clone(&stepped.meta), LiveIndex::new(None, TrieConfig::default()),
            LineageKeys::for_tests()).unwrap();
        assert!(!reads_unfollowed(&restored), "nor does a head rebuilt from the stepped catalog");
        let resident = stepped.make_resident(&[docs()]).await.unwrap();
        assert_eq!(resident.snapshot.trie_entries(&docs()).len(), 1, "a resident head reads the file");
        assert!(!reads_unfollowed(&resident), "through its successor");
    }

    #[tokio::test]
    async fn ordered_catalog_apply_returns_the_replay_noop() {
        use crate::catalog::Decision;

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (_, both) = flushed_head(&store);
        let before = both.catalog.with_sealed_sketches(&store).await.unwrap().top_digest().unwrap();
        let event = flush(docs(), 2, 10);
        let verdict = both.apply_catalog_event(Pos(5), &event).await.unwrap();
        assert!(matches!(verdict, CatalogApplyOutcome::Unchanged(CatalogRefusal(Decision::AlreadyApplied))));
        assert_eq!(both.catalog.with_sealed_sketches(&store).await.unwrap().top_digest().unwrap(), before);
        assert_eq!(both.catalog.at(), Pos(4));
        assert_eq!(both.snapshot.trie_entries(&docs()).len(), 1);
    }

    #[tokio::test]
    async fn ordered_catalog_retires_cold_tables_together_and_reopens_their_first_retirement() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (_, both) = flushed_head(&store);
        let prior = both.image().unwrap();
        let prior = prior.with_sealed_sketches(&store).await.unwrap();
        let delta = prior.write_delta(&empty(&store).catalog, Pos(4)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let head = HeadState::install(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(0)),
            LiveIndex::new(None, TrieConfig::default()), LineageKeys::for_tests()).await.unwrap();
        let tables = [docs(), other()];
        let as_of = Timestamp(18);
        assert!(tables.iter().all(|table| !head.catalog.is_resident(table)));
        let event = CatalogEvent::RetireTables(DropTableBatch::new(tables.to_vec(), as_of).unwrap());
        let CatalogApplyOutcome::Applied(next) = head.apply_catalog_event(Pos(5), &event).await.unwrap() else {
            panic!("the batch must retire both tables");
        };
        assert_eq!(next.catalog.at(), Pos(5));
        for table in &tables {
            assert!(next.catalog.resident_tries(table).unwrap().files().is_empty());
            assert_eq!(head.catalog.tries(table).await.unwrap().files().len(), 1);
            assert_eq!(next.snapshot.trie_catalog().retired_as_of(table), Some(as_of));
        }

        let repeat = CatalogEvent::RetireTables(DropTableBatch::new(tables.to_vec(), Timestamp(19)).unwrap());
        let CatalogApplyOutcome::Applied(next) = next.apply_catalog_event(Pos(6), &repeat).await.unwrap() else {
            panic!("the repeated retirement must advance the cursor");
        };
        let delta = next.image().unwrap().with_sealed_sketches(&store).await.unwrap().write_delta(&prior, Pos(6)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        let reopened = HeadState::install(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(0)),
            LiveIndex::new(None, TrieConfig::default()), LineageKeys::for_tests()).await.unwrap();
        let reopened = reopened.make_resident(&[TableRef::new("public", "unrelated")]).await.unwrap();
        for table in &tables {
            assert!(!reopened.catalog.is_resident(table));
            let retirement = reopened.catalog.retirement(table).unwrap();
            assert_eq!((retirement.at, retirement.as_of), (Pos(5), as_of));
            assert_eq!(reopened.snapshot.trie_catalog().retired_as_of(table), Some(as_of));
        }
    }

    #[tokio::test]
    async fn an_installed_table_enters_the_scan_view_once_made_resident() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (_, both) = flushed_head(&store);
        let bare = both.catalog.with_sealed_sketches(&store).await.unwrap().write_delta(&empty(&store).catalog, Pos(4)).unwrap();
        for (key, bytes) in bare.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        assert!(HeadState::install(bare.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)), LiveIndex::new(None, TrieConfig::default()), LineageKeys::for_tests()).await.is_err(),
            "an image without fold metadata cannot be resumed");
        let delta = both.image().unwrap().with_sealed_sketches(&store).await.unwrap().write_delta(&empty(&store).catalog, Pos(4)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }

        let head = HeadState::install(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)), LiveIndex::new(None, TrieConfig::default()), LineageKeys::for_tests()).await.unwrap();
        assert_eq!(head.cut(), both.cut(), "the fold metadata is restored from the root");
        let limits = FoldMetaLimits { tables: 3, ..FoldMetaLimits::default() };
        assert_eq!(head.meta.limits(), FoldMetaLimits::default(), "limits are not part of the image");
        assert_eq!(head.with_limits(limits).meta.limits(), limits);
        assert!(head.snapshot.trie_entries(&docs()).is_empty(), "an installed table's leaves are not read until a request needs them");
        let resident = head.make_resident(&[docs()]).await.unwrap();
        assert_eq!(resident.snapshot.trie_entries(&docs()).len(), 1);
        assert!(resident.snapshot.trie_entries(&other()).is_empty());
    }

    /// An object name under a producer's allocation, which a published object's store key requires.
    fn allocated(seq: u64) -> ObjectName {
        let mut database_id = [0x11; 32];
        database_id[..16].fill(0);
        database_id[22] = 0x41;
        database_id[24] = 0x81;
        ObjectName { database_id: DatabaseId(database_id), seq }
    }

    /// The file `flush(docs(), 3, 10)` publishes.
    fn flushed_docs() -> ObjectName { ObjectName { database_id: DatabaseId([9; 32]), seq: 10 } }

    /// The head with `docs`' rows 1 to 3 flushed, and that head once an erase of row 2 is folded at 5.
    fn erased_head(store: &Arc<dyn ObjectStore>) -> (HeadState, HeadState) {
        erased_head_with(store, PageCache::new(MemoryBudget::new(1 << 22)))
    }

    fn erased_head_with(store: &Arc<dyn ObjectStore>, cache: Arc<PageCache>) -> (HeadState, HeadState) {
        let memory = MemoryBudget::new(1 << 24);
        let live = [1, 2, 3].iter().fold(LiveIndex::new(None, TrieConfig::default()), |live, id| put(&live, &docs(), *id, &memory)).seal();
        let empty = empty_with(store, cache);
        let registered = empty.catalog.with_allocations_of(&registry()).unwrap();
        let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, LineageKeys::for_tests()).unwrap();
        let flushed = head.step(Pos(4), &flush(docs(), 3, 10)).unwrap();
        let (taints, _notice) = crate::catalog::Taint::erased(Pos(5), Timestamp(5), vec![(docs(), event(&docs(), 2).iid, 0)]);
        let erased = flushed.step(Pos(5), &taints[0]).unwrap();
        (flushed, erased)
    }

    /// The `Publish` of a rewrite of `docs`' flushed file that masks the erase at 5, whose one output holds the rows
    /// `ids`, with the output's sealed meta file stored under its key; and that key.
    async fn masked_rewrite(store: &Arc<dyn ObjectStore>, ids: &[i64]) -> (CatalogEvent, rtdb_storage::ObjectKey) {
        use sha2::Digest as _;

        let events: Vec<_> = ids.iter().map(|id| event(&docs(), *id)).collect();
        let put = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64))]);
        let page = rtdb_format::data::copy_event_batch_with_recency(&events, Some(put), None, false).unwrap();
        let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, LineageKeys::for_tests().stats_seed()).sketching();
        metadata.write_leaf(&page).unwrap();
        let bytes = metadata.finish().unwrap().0.write().unwrap();
        let (data, meta) = (allocated(20), allocated(21));
        let key = rtdb_storage::ObjectKey::new(rtdb_format::keys::published_object_key(meta).unwrap()).unwrap();
        let digest: [u8; 32] = sha2::Sha256::digest(&bytes).into();
        let length = bytes.len() as u64;
        store.put(&key, bytes.into()).await.unwrap();
        let output = ObjectRef { name: data, digest: [20; 32] };
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject { sealed: None, name: Some(data.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
            metadata: Some(publication::PhysicalObject { sealed: None, name: Some(meta.into()), sha256: Some(digest.to_vec()), length: Some(length), version: None }),
            trie_key: Some(TrieKey::l0(Pos(20)).unwrap().to_string()),
            ..Default::default()
        };
        let publication = Publication { table_oid: registry().entry(&docs()).unwrap().oid, base: Pos(4), inputs: vec![flushed_docs()], tail: None,
            outputs: vec![output], drop_markers_below: None, absorbs_erase: Some(Pos(5)), horizon: None };
        (CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap()), key)
    }

    fn sketches(head: &HeadState) -> BTreeMap<String, Vec<u8>> {
        head.catalog.table_catalog().metadata(&docs()).unwrap().hlls.clone()
    }

    fn estimate(sketches: &BTreeMap<String, Vec<u8>>, column: &str) -> f64 {
        rtdb_format::hll::Hll::from_bytes(sketches[column].clone()).unwrap().estimate().round()
    }

    #[tokio::test]
    async fn a_masked_rewrite_restores_the_distinct_estimate_from_its_outputs_without_the_erased_values() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (flushed, erased) = erased_head(&store);
        assert_eq!(estimate(&sketches(&flushed), "_id"), 3.0);
        assert!(sketches(&erased).is_empty(), "the erase drops the sketches that may hold row 2");

        let (rewrite, key) = masked_rewrite(&store, &[1, 3]).await;
        assert_eq!(erased.step(Pos(6), &rewrite).unwrap_err().code, "rtdb.index/head-step",
            "an erase-absorbing publication is folded only once its outputs' sketches are read");
        let rewritten = erased.make_event_resident(&rewrite).await.unwrap().step(Pos(6), &rewrite).unwrap();
        let output = rtdb_format::metadata::MetadataFile::read(store.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec().into()).unwrap();
        assert_eq!(Some(sketches(&rewritten)), output.column_sketches().unwrap());
        assert_eq!(estimate(&sketches(&rewritten), "_id"), 2.0);
    }

    #[tokio::test]
    async fn replay_and_the_ordered_apply_fold_the_same_sketches_from_a_masked_rewrite() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (_, erased) = erased_head(&store);
        let (rewrite, key) = masked_rewrite(&store, &[1, 3]).await;
        let replayed = erased.make_event_resident(&rewrite).await.unwrap().step(Pos(6), &rewrite).unwrap();
        let CatalogApplyOutcome::Applied(applied) = erased.apply_catalog_event(Pos(6), &rewrite).await.unwrap() else {
            panic!("the rewrite absorbs the erase it witnesses");
        };
        assert!(!sketches(&applied).is_empty());
        assert_eq!(sketches(&replayed), sketches(&applied));
        assert_eq!(replayed.catalog.with_sealed_sketches(&store).await.unwrap().top_digest().unwrap(),
            applied.catalog.with_sealed_sketches(&store).await.unwrap().top_digest().unwrap());

        store.delete(&key).await.unwrap();
        replayed.make_event_resident(&rewrite).await
            .expect("a rewrite the catalog already records is not read again, as its outputs may since be collected");
    }

    #[tokio::test]
    async fn a_cache_sized_at_nothing_funds_an_outputs_sketch_read_from_the_writers_budget_and_refuses_cleanly_without_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (rewrite, _) = masked_rewrite(&store, &[1, 3]).await;
        let (_, funded) = erased_head_with(&store, PageCache::funding_reads_from(MemoryBudget::new(0), MemoryBudget::new(1 << 24)));
        let rewritten = funded.make_event_resident(&rewrite).await.unwrap().step(Pos(6), &rewrite).unwrap();
        assert_eq!(estimate(&sketches(&rewritten), "_id"), 2.0);

        let (_, unfunded) = erased_head_with(&store, PageCache::new(MemoryBudget::new(0)));
        let refused = unfunded.make_event_resident(&rewrite).await.unwrap_err();
        assert!(refused.is(rtdb_types::AnomalyKind::ResourceExhausted), "a retryable refusal, not a fold without the sketches");
        let refused = unfunded.apply_catalog_event(Pos(6), &rewrite).await.unwrap_err();
        assert!(refused.is(rtdb_types::AnomalyKind::ResourceExhausted));
    }

    #[test]
    fn planning_reads_no_sketch_of_a_table_another_lineage_database_erased_from() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let (flushed, _) = erased_head(&store);
        let subjects = crate::footprint::ErasedSubjects {
            t_e: Timestamp(5), tables: BTreeMap::from([(docs(), BTreeMap::from([(event(&docs(), 2).iid, u64::MAX)]))]),
        };
        let mut ledger = crate::LineageErasures::default();
        ledger.add(&subjects);

        let mut own = crate::LineageErasures::default();
        own.extend(&ledger);
        assert!(flushed.with_lineage_erasures(Arc::new(own)).snapshot.column_sketches(&docs()).is_some(),
            "the database's own erase drops its sketches through its log");
        let mut inherited = crate::LineageErasures::default();
        inherited.extend_inherited(&ledger);
        let descendant = flushed.with_lineage_erasures(Arc::new(inherited));
        assert_eq!(descendant.snapshot.column_sketches(&docs()), None);

        let oid = descendant.catalog.table_catalog().entry(&docs()).unwrap().oid;
        let drop = CatalogEvent::DropSketches(vec![rtdb_format::db_log::DroppedSketches { oid, through: 5 }]);
        let dropped = descendant.step(Pos(1_000), &drop).unwrap();
        let meta = dropped.catalog.table_catalog().metadata(&docs()).cloned().unwrap();
        assert_eq!(meta.sketches_dropped, Some(crate::SketchDrop { at: Pos(1_000), through: Timestamp(5) }));
        assert_eq!(dropped.snapshot.column_sketches(&docs()).map(BTreeMap::len), Some(0),
            "planning reads the table's sketches again once its log drops them for the erase");
    }
}
