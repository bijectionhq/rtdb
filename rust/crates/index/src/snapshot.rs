use rtdb_types::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::any::{Any, TypeId};

use rtdb_types::{Anomaly, CatalogCheckpoint, CatalogCut, LineageKeys, LogicalType, OwnedRelation, Result, StatsSeed, TableIids, TableRef, Timestamp, TransactionKey, kernel::Pos};

use crate::{CatalogTrie, LiveIndex, LiveTable, StagedWrite, TableCatalog, TableEntry, TrieCatalog, absent_type};

#[derive(Clone)]
struct CatalogRead { permit: Arc<dyn std::any::Any + Send + Sync> }

impl std::fmt::Debug for CatalogRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("CatalogRead").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct SnapshotMemos(parking_lot::Mutex<BTreeMap<TypeId, Arc<dyn Any + Send + Sync>>>);

impl std::fmt::Debug for SnapshotMemos {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SnapshotMemos").finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct VisibleState {
    trie_catalog: Arc<TrieCatalog>,
    table_catalog: Arc<TableCatalog>,
    durable: Arc<LiveIndex>,
    layered: BTreeMap<TableRef, Vec<Arc<LiveTable>>>,
    basis: Option<TransactionKey>,
    system_time_cap: Option<Timestamp>,
    /// The history floor [`crate::read::read`] admitted this snapshot above: no cap may lower it below.
    read_floor: Timestamp,
    lineage_keys: LineageKeys,
    erased: Arc<crate::LineageErasures>,
    remask: Option<RemaskHandle>,
    memos: SnapshotMemos,
}

/// A [`crate::lineage_erasures::Remask`], which a snapshot carries without printing.
#[derive(Clone)]
struct RemaskHandle(Arc<dyn crate::lineage_erasures::Remask>);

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
            basis: self.basis,
            system_time_cap: self.system_time_cap,
            read_floor: self.read_floor,
            lineage_keys: self.lineage_keys.clone(),
            erased: Arc::clone(&self.erased),
            remask: self.remask.clone(),
            memos: SnapshotMemos::default(),
        }
    }
}

impl VisibleState {
    fn applied_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> + 'a {
        self.durable.table_segments(table)
    }

    fn contains_table(&self, table: &TableRef) -> bool {
        self.table_catalog.tables().contains_key(table)
            || self.applied_segments(table).next().is_some()
            || self.layered.contains_key(table)
    }

    fn require_virgin_adoption(&self, write: &StagedWrite) -> Result<()> {
        for (table, effect) in write.tables() {
            if effect.is_adopted_history()
                && (self.contains_table(table) || self.trie_catalog.iter_tries(table).next().is_some())
            {
                return Err(Anomaly::incorrect("rtdb.index/adoption-destination", "Adopted history requires a virgin destination"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct CatalogPublication {
    pub cut: CatalogCut,
    pub checkpoint: CatalogCheckpoint,
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    visible: Arc<VisibleState>,
    catalog_publication: Option<CatalogPublication>,
    holds: ReadHolds,
}

/// What a snapshot keeps alive for its readers: the custody its storage owner granted over the catalog, an in-memory
/// serving selection's custody with its deadline, and the certified read.
#[derive(Clone, Debug, Default)]
struct ReadHolds {
    catalog: Option<CatalogRead>,
    custody: Option<(CatalogRead, tokio::time::Instant)>,
    certified: Option<Arc<rtdb_metrics::authority_trace::CertifiedRead>>,
}

/// Routing coordinates carried by the captured catalog and its applied event
/// inventories. A query may lower the system cap, so these physical counts
/// are upper bounds at a lowered cut. Zero still proves positive exhaustion.
#[derive(Clone, Copy, Debug)]
pub struct OwnedRoutingInventory {
    pub data_events: i64,
    pub log_events: i64,
    pub mask_events: i64,
    has_data_tries: bool,
    has_log_tries: bool,
}

impl OwnedRoutingInventory {
    pub fn data_exhausted(self) -> bool {
        self.data_events == 0 && self.mask_events == 0 && !self.has_data_tries
    }

    pub fn log_exhausted(self) -> bool {
        self.data_exhausted() && self.log_events == 0 && !self.has_log_tries
    }
}

impl Snapshot {
    pub fn new(trie_catalog: Arc<TrieCatalog>, table_catalog: Arc<TableCatalog>, live: Arc<LiveIndex>, lineage_keys: LineageKeys) -> Self {
        let basis = live.latest_completed_tx();
        let system_time_cap = basis.map(|key| key.system_time);
        Self {
            visible: Arc::new(VisibleState {
                trie_catalog, table_catalog, durable: live, layered: BTreeMap::new(),
                basis, system_time_cap, read_floor: Timestamp::MIN, lineage_keys, erased: crate::LineageErasures::none(), remask: None, memos: SnapshotMemos::default(),
            }),
            catalog_publication: None, holds: ReadHolds::default(),
        }
    }

    /// The key of this database's lineage, which every iid it writes or looks up is derived under.
    pub fn lineage_keys(&self) -> &LineageKeys { &self.visible.lineage_keys }

    /// The iids of `table` in this database.
    pub fn iids(&self, table: &TableRef) -> TableIids { self.visible.lineage_keys.table(table) }

    /// The iids `table`'s rows are found under by their `_id`.
    /// Refuses [`crate::store::store_keys_table`], whose rows carry the store table's iids.
    pub fn id_iids(&self, table: &TableRef) -> Result<TableIids> {
        if *table == crate::store::store_keys_table() {
            return Err(Anomaly::fault("rtdb.index/store-keys-not-id-keyed", "The store key index is not keyed by its rows' _id"));
        }
        Ok(self.iids(table))
    }

    /// The erases of this database's lineage chain its reads apply: every version they name at or below their `t_e`
    /// reads as absent, unflushed rows included.
    pub fn lineage_erasures(&self) -> &Arc<crate::LineageErasures> { &self.visible.erased }

    /// The same snapshot reading under `erased`.
    pub fn with_lineage_erasures(mut self, erased: Arc<crate::LineageErasures>) -> Self {
        self.visible = Arc::new(VisibleState { erased, ..(*self.visible).clone() });
        self
    }

    /// The same snapshot, whose reads ask `remask` once for what a missing key's explanation may have missed.
    pub fn with_remask(mut self, remask: Arc<dyn crate::lineage_erasures::Remask>) -> Self {
        self.visible = Arc::new(VisibleState { remask: Some(RemaskHandle(remask)), ..(*self.visible).clone() });
        self
    }

    /// This snapshot's lineage erasures re-read once past its ancestors' moved marks; `None` where none moved or no
    /// re-read applies.
    pub async fn remasked(&self) -> rtdb_types::Result<Option<Arc<crate::LineageErasures>>> {
        match &self.visible.remask {
            Some(RemaskHandle(remask)) => remask.remasked(&self.visible.erased).await,
            None => Ok(None),
        }
    }

    /// `table`'s column sketches as planning reads them: none where an erase another database of the lineage issued
    /// names the table after the last `SketchesDropped` its log folded for it.
    pub fn column_sketches(&self, table: &TableRef) -> Option<&BTreeMap<String, Vec<u8>>> {
        let meta = self.visible.table_catalog.metadata(table)?;
        let inherited = self.visible.erased.inherited_t_e(table);
        if inherited.is_some_and(|t_e| meta.sketches_dropped.is_none_or(|drop| !drop.covers(t_e))) { return None; }
        Some(&meta.hlls)
    }

    /// The seeds this database's meta-file blooms and column sketches are hashed under.
    pub fn stats_seed(&self) -> StatsSeed { self.visible.lineage_keys.stats_seed() }

    /// The oids and keyed iids fold metadata names this snapshot's rows by.
    pub fn addresses(&self) -> crate::fold_meta::Addresses<'_> {
        crate::fold_meta::Addresses::new(&self.visible.table_catalog, &self.visible.lineage_keys)
    }

    fn mutate_visible(&mut self, mutate: impl FnOnce(&mut VisibleState) -> Result<()>) -> Result<()> {
        let mut next = (*self.visible).clone();
        mutate(&mut next)?;
        self.visible = Arc::new(next);
        Ok(())
    }

    pub(crate) fn with_catalog_publication(mut self, publication: Option<CatalogPublication>) -> Self {
        self.catalog_publication = publication;
        self
    }

    /// The same snapshot over another file view of its tables.
    pub fn with_trie_catalog(mut self, trie_catalog: Arc<TrieCatalog>) -> Self {
        self.visible = Arc::new(VisibleState { trie_catalog, ..(*self.visible).clone() });
        self
    }

    pub fn with_primary_base(mut self, base: &Self) -> Self {
        self.visible = Arc::new(VisibleState {
            trie_catalog: Arc::clone(&base.visible.trie_catalog),
            table_catalog: Arc::clone(&base.visible.table_catalog),
            ..(*self.visible).clone()
        });
        self
    }
    /// Returns the conservative installed prefix captured with this physical catalog.
    /// Callers must also bind the opened database and storage before comparing cuts across nodes.
    pub fn catalog_cut(&self) -> Option<CatalogCut> { self.catalog_publication.map(|publication| publication.cut) }

    /// The published checkpoint captured with the installed replica prefix.
    pub fn catalog_checkpoint(&self) -> Option<CatalogCheckpoint> {
        self.catalog_publication.map(|publication| publication.checkpoint)
    }

    /// Transfers custody a storage owner granted for this captured catalog into this snapshot and its clones.
    pub fn with_catalog_read(mut self, permit: Arc<dyn std::any::Any + Send + Sync>) -> Self {
        self.holds.catalog = Some(CatalogRead { permit });
        self
    }
    /// Retains an in-memory serving selection through evaluation and delivery.
    pub fn with_read_custody(mut self, permit: Arc<dyn std::any::Any + Send + Sync>, deadline: tokio::time::Instant) -> Self {
        self.holds.custody = Some((CatalogRead { permit }, deadline));
        self
    }

    pub fn read_custody_deadline(&self) -> Option<tokio::time::Instant> {
        self.holds.custody.as_ref().map(|(_, deadline)| *deadline)
    }

    /// Clones the storage custody that was attached when the catalog was captured.
    pub fn catalog_read_permit<T: std::any::Any + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.holds.catalog.as_ref()?.permit).downcast().ok()
    }
    pub fn with_certified_read(mut self, read: Arc<rtdb_metrics::authority_trace::CertifiedRead>) -> Self {
        self.holds.certified = Some(read);
        self
    }
    pub fn certified_read(&self) -> Option<&Arc<rtdb_metrics::authority_trace::CertifiedRead>> {
        self.holds.certified.as_ref()
    }
    /// Retains catalog, read-custody and certified-read permits without pinning in-memory live batches.
    pub fn delivery_custody(&self) -> Arc<dyn std::any::Any + Send + Sync> {
        Arc::new((
            self.holds.catalog.clone(),
            self.holds.custody.as_ref().map(|(read, _)| read.clone()),
            self.holds.certified.clone(),
        ))
    }
    pub fn tx_basis(&self) -> Option<TransactionKey> { self.visible.basis }
    /// Owns derived state for this immutable snapshot and its clones.
    pub fn memo<T: Any + Default + Send + Sync>(&self) -> Arc<T> {
        let mut memos = self.visible.memos.0.lock();
        Arc::clone(memos.entry(TypeId::of::<T>()).or_insert_with(|| Arc::new(T::default())))
            .downcast().expect("memo type matches its key")
    }
    pub fn serving_search<T: std::any::Any>(&self) -> Option<&T> { self.visible.durable.search.as_ref()?.get() }
    /// Whether a transaction's own uncommitted writes are layered over this snapshot.
    pub fn has_overlays(&self) -> bool { !self.visible.layered.is_empty() }
    pub fn system_time_cap(&self) -> Option<Timestamp> { self.visible.system_time_cap }
    /// Bounds a clone's owned overlay map, table names and segment references; immutable index buffers stay shared.
    pub fn clone_allocation_bound(&self) -> Result<usize> {
        let overflow = || Anomaly::incorrect("rtdb.index/snapshot-size", "Snapshot clone metadata exceeds addressable memory").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded);
        self.visible.layered.iter().try_fold(std::mem::size_of::<Self>(), |bytes, (table, segments)| {
            bytes.checked_add(table.schema.len()).and_then(|bytes| bytes.checked_add(table.table.len()))
                .and_then(|bytes| segments.len().checked_mul(std::mem::size_of::<Arc<LiveTable>>()).and_then(|segments| bytes.checked_add(segments)))
                .and_then(|bytes| bytes.checked_add(512)).ok_or_else(overflow)
        })
    }
    pub(crate) fn with_read_floor(mut self, floor: Timestamp) -> Self {
        if self.visible.read_floor != floor {
            self.visible = Arc::new(VisibleState { read_floor: floor, ..(*self.visible).clone() });
        }
        self
    }

    /// Keeps this generation's catalog and live buffers; `None` leaves system time uncapped.
    /// A supplied cap beyond the captured transaction head returns an error, and one below the read's history floor
    /// refuses `rtdb/history-window`.
    pub fn with_system_time_cap(mut self, cap: Option<Timestamp>) -> Result<Self> {
        if let Some(cap) = cap && cap < self.visible.read_floor {
            return Err(crate::read::history_window(self.visible.read_floor));
        }
        if cap.is_some_and(|cap| self.visible.basis.is_none_or(|basis| cap > basis.system_time)) {
            return Err(Anomaly::incorrect("rtdb.index/future-read-basis", "Query basis exceeds the captured partition head"));
        }
        if self.visible.system_time_cap != cap {
            self.mutate_visible(|visible| { visible.system_time_cap = cap; Ok(()) })?;
        }
        Ok(self)
    }
    pub fn live(&self) -> &LiveIndex { &self.visible.durable }
    pub fn live_ref(&self) -> &Arc<LiveIndex> { &self.visible.durable }
    pub fn trie_catalog(&self) -> &TrieCatalog { &self.visible.trie_catalog }
    pub fn trie_catalog_ref(&self) -> &Arc<TrieCatalog> { &self.visible.trie_catalog }
    pub fn table_catalog(&self) -> &TableCatalog { &self.visible.table_catalog }
    pub(crate) fn shared_table_catalog(&self) -> &Arc<TableCatalog> { &self.visible.table_catalog }
    pub fn table_entry(&self, table: &TableRef) -> Option<&TableEntry> { self.visible.table_catalog.entry(table) }
    pub fn trie_entries(&self, table: &TableRef) -> Vec<&CatalogTrie> { self.visible.trie_catalog.current_tries(table) }
    /// The files of `table` that may hold rows of a position in `(after, upper]`, the one starting lowest first, so a
    /// change feed from an old position reads no file that ends before it.
    pub fn trie_entries_covering(&self, table: &TableRef, after: Pos, upper: Pos) -> Vec<&CatalogTrie> {
        let mut tries = self.trie_entries(table).into_iter().filter(|trie| trie.covers(after, upper)).collect::<Vec<_>>();
        tries.sort_by_key(|trie| (trie.first.unwrap_or(Pos(0)), trie.key.through()));
        tries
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
            segments.iter().map(move |segment| (table, segment.column_types()))
        });
        schema_sources_bound(database, catalog.chain(applied).chain(overlays))
    }
    /// Bounds the schema merge for just one table in this snapshot.
    pub fn table_schema_allocation_bound(&self, database: &str, table: &TableRef) -> Result<usize> {
        let catalog = self.visible.table_catalog.metadata(table).map(|metadata| &metadata.column_types);
        let live = self.visible.applied_segments(table)
            .chain(self.visible.layered.get(table).into_iter().flatten())
            .map(|segment| segment.column_types());
        schema_sources_bound(database, catalog.into_iter().chain(live).map(|types| (table, types)))
    }
    pub fn column_names(&self, table: &TableRef) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        if let Some(metadata) = self.visible.table_catalog.metadata(table) { names.extend(metadata.column_types.keys().cloned()); }
        for durable in self.visible.applied_segments(table) { names.extend(durable.column_types().keys().cloned()); }
        for segment in self.visible.layered.get(table).into_iter().flatten() { names.extend(segment.column_types().keys().cloned()); }
        names
    }

    /// Borrows segments from newest to oldest; the live index holds only rows above the catalog's flushed cut.
    pub fn iter_segments<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a Arc<LiveTable>> {
        let overlays = self.visible.layered.get(table).into_iter().flat_map(|layers| layers.iter().rev());
        overlays.chain(self.visible.applied_segments(table))
    }

    /// Counts all events admitted for this relation, including live and staged
    /// events. A flush transfers those events into the catalog's cumulative count.
    pub fn relation_event_frontier(&self, table: &TableRef) -> Result<i64> {
        let durable = self.visible.table_catalog.metadata(table).map_or(0, |metadata| metadata.row_count);
        if durable < 0 { return Err(Anomaly::fault("rtdb.index/relation-frontier", "Invalid durable relation event frontier")); }
        self.iter_segments(table).try_fold(durable, |count, segment| {
            count.checked_add(i64::from(segment.row_count())).ok_or_else(|| {
                Anomaly::fault("rtdb.index/relation-frontier", "Relation event frontier overflow")
            })
        })
    }

    /// Capture one admitted physical relation. Live resolution, compaction
    /// and replay all contribute through the same relation event frontiers.
    pub fn owned_routing_inventory(&self, owner: &str, relation: &OwnedRelation) -> Result<OwnedRoutingInventory> {
        let data = relation.table(owner);
        let db_log = relation.change_log(owner)?;
        Ok(OwnedRoutingInventory {
            data_events: self.relation_event_frontier(&data)?,
            log_events: self.relation_event_frontier(&db_log)?,
            mask_events: self.relation_event_frontier(&relation.purge_table(owner))?,
            has_data_tries: self.visible.trie_catalog.has_current_tries(&data),
            has_log_tries: self.visible.trie_catalog.has_current_tries(&db_log),
        })
    }

    /// Newer delta segments precede older ones, preserving operation order at equal system times.
    pub fn segments(&self, table: &TableRef) -> Vec<Arc<LiveTable>> { self.iter_segments(table).cloned().collect() }

    /// Confirms that every put in this table's captured scan inputs uses the IID derived from its document ID.
    /// A serving trie, a mismatched ID, or an unverified live segment leaves the relationship unproved.
    pub fn has_canonical_entity_iids(&self, table: &TableRef) -> bool {
        let iids = self.iids(table);
        !self.visible.trie_catalog.has_current_tries(table)
            && self.iter_segments(table).all(|segment| segment.has_canonical_entity_iids(&iids))
    }

    pub fn declared_columns(&self, table: &TableRef) -> StructFields<LogicalType> {
        let mut declarations = self.visible.table_catalog.metadata(table)
            .map_or_else(StructFields::new, |metadata| metadata.declared_columns.clone());
        for live in self.visible.applied_segments(table) {
            crate::catalog::add_declarations(&mut declarations, live.declared_columns());
        }
        declarations
    }

    /// A table's column types: the table catalog's joined with each live segment's.
    pub fn column_types(&self, table: &TableRef) -> StructFields<LogicalType> {
        self.column_types_for(table, self.column_names(table))
    }
    pub fn column_types_for(&self, table: &TableRef, columns: impl IntoIterator<Item = String>) -> StructFields<LogicalType> {
        let sources: Vec<_> = self.visible.applied_segments(table).chain(self.visible.layered.get(table).into_iter().flatten())
            .map(|segment| segment.column_types()).collect();
        let absent: Vec<_> = sources.iter().map(|types| absent_type(types)).collect();
        columns.into_iter().map(|name| {
            let mut ty = self.visible.table_catalog.contributed_type(table, &name);
            for (types, absent) in sources.iter().zip(&absent) { ty = ty.join(types.get(&name).unwrap_or(absent)); }
            (name, ty)
        }).collect()
    }

    /// Layers a transaction's own segments over this snapshot, as staging its whole write would.
    pub fn with_transaction_segments(&self, tx_key: rtdb_types::TransactionKey, segments: &std::collections::BTreeMap<TableRef, Arc<LiveTable>>) -> Result<Self> {
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            for (table, segment) in segments { visible.layered.entry(table.clone()).or_default().push(Arc::clone(segment)); }
            if segments.keys().any(|table| visible.table_catalog.entry(table).is_none()) {
                visible.table_catalog = Arc::new(visible.table_catalog.with_entries_for(segments.keys().cloned())?);
            }
            visible.basis = Some(tx_key);
            visible.system_time_cap = Some(tx_key.system_time);
            Ok(())
        })?;
        Ok(next)
    }
    pub(crate) fn require_virgin_adoption(&self, write: &StagedWrite) -> Result<()> {
        self.visible.require_virgin_adoption(write)
    }

    /// This snapshot with `write`, a committed transaction's, applied to its durable live index, where a flush cut
    /// finds and freezes it; [`Self::with_staged`] only layers a decided write over the durable head.
    pub fn with_applied(&self, write: &StagedWrite) -> Result<Self> {
        let mut next = self.clone();
        next.mutate_visible(|visible| {
            if !visible.layered.is_empty() {
                return Err(Anomaly::incorrect("rtdb.index/overlay-order", "A committed write applies under no staged overlay"));
            }
            if write.predecessor() != visible.basis {
                return Err(Anomaly::incorrect("rtdb.index/overlay-order", "A committed write does not follow the snapshot basis"));
            }
            visible.require_virgin_adoption(write)?;
            visible.durable = Arc::new(visible.durable.apply(write)?);
            if write.registers_tables(&visible.table_catalog) {
                visible.table_catalog = Arc::new(write.register_tables(&visible.table_catalog)?);
            }
            visible.basis = Some(write.tx_key());
            visible.system_time_cap = Some(write.tx_key().system_time);
            Ok(())
        })?;
        Ok(next)
    }

    pub fn with_staged(&self, staged: &[Arc<StagedWrite>]) -> Result<Self> {
        let mut next = self.clone();
        if staged.is_empty() { return Ok(next); }
        next.mutate_visible(|visible| {
            for write in staged {
                if write.predecessor() != visible.basis {
                    return Err(Anomaly::incorrect("rtdb.index/overlay-order", "Staged overlay does not follow the snapshot basis"));
                }
                visible.require_virgin_adoption(write)?;
                for (table, segment) in write.staged_segments()? {
                    visible.layered.entry(table.clone()).or_default().push(Arc::clone(segment));
                }
                if write.registers_tables(&visible.table_catalog) {
                    visible.table_catalog = Arc::new(write.register_tables(&visible.table_catalog)?);
                }
                visible.basis = Some(write.tx_key());
                visible.system_time_cap = Some(write.tx_key().system_time);
            }
            Ok(())
        })?;
        Ok(next)
    }
}

fn schema_sources_bound<'a>(
    database: &str,
    sources: impl Iterator<Item = (&'a TableRef, &'a StructFields<LogicalType>)>,
) -> Result<usize> {
    let overflow = || Anomaly::incorrect("rtdb.index/schema-size", "Schema allocation bound exceeds addressable memory").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded);
    let mut bytes = 4096usize;
    for (table, types) in sources {
        bytes = bytes.checked_add(database.len()).and_then(|n| n.checked_add(table.schema.len()))
            .and_then(|n| n.checked_add(table.table.len())).and_then(|n| n.checked_add(1024)).ok_or_else(overflow)?;
        for (name, ty) in types {
            let retained = ty.retained_bytes()?;
            bytes = bytes.checked_add(name.len()).and_then(|n| n.checked_add(512))
                .and_then(|n| n.checked_add(retained)).ok_or_else(overflow)?;
        }
    }
    bytes.checked_mul(16).ok_or_else(overflow)
}

#[cfg(test)]
#[test]
fn the_store_key_index_refuses_iids_derived_from_its_id() {
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, rtdb_trie::TrieConfig::default())), LineageKeys::for_tests());
    let refused = snapshot.id_iids(&crate::store::store_keys_table()).unwrap_err();
    assert_eq!(refused.code, "rtdb.index/store-keys-not-id-keyed");
    assert!(snapshot.id_iids(&crate::store::store_table()).is_ok());
}

#[cfg(test)]
mod owned_routing_tests {
    use super::OwnedRoutingInventory;

    #[test]
    fn an_empty_inventory_has_no_data_log_tries_or_masks() {
        let empty = OwnedRoutingInventory {
            data_events: 0,
            log_events: 0,
            mask_events: 0,
            has_data_tries: false,
            has_log_tries: false,
        };
        assert!(empty.log_exhausted());
        assert!(!(OwnedRoutingInventory { mask_events: 1, ..empty }).data_exhausted());
        assert!(!(OwnedRoutingInventory { has_data_tries: true, ..empty }).data_exhausted());
        assert!(!(OwnedRoutingInventory { has_log_tries: true, ..empty }).log_exhausted());
        assert!(!(OwnedRoutingInventory { log_events: 1, ..empty }).log_exhausted());
    }
}

#[test]
fn column_types_are_joined_again_under_another_table_catalog() {
    let state = crate::PartitionState::empty(Default::default(), LineageKeys::for_tests()).unwrap();
    let key = TransactionKey { tx_id: rtdb_types::TxId(0), system_time: Timestamp(10) };
    let mut transaction = crate::live::TransactionBuffer::new(state.value().snapshot(), key, rtdb_columnar::MemoryBudget::new(1 << 24)).unwrap();
    let table = TableRef::new("public", "docs");
    transaction.put(table.clone(), StructFields::from([("_id".into(), rtdb_types::Value::I64(1)), ("v".into(), rtdb_types::Value::I64(2))]), rtdb_types::Interval::default()).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    let applied = state.value().snapshot();
    let types = applied.column_types(&table);
    assert_eq!(types, applied.column_types_for(&table, applied.column_names(&table)));
    assert!(types.get("v").is_some());
    let other = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), Arc::clone(&applied.visible.durable), LineageKeys::for_tests());
    assert_eq!(other.column_types(&table), other.column_types_for(&table, other.column_names(&table)));
}

#[test]
fn ordered_index_snapshot_memos_follow_the_captured_basis() {
    #[derive(Default)]
    struct Memo;
    let transaction = TransactionKey { tx_id: rtdb_types::TxId(1), system_time: Timestamp(10) };
    let live = LiveIndex::new(Some(transaction), rtdb_trie::TrieConfig::default());
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), Arc::new(live), LineageKeys::for_tests());
    let memo = snapshot.memo::<Memo>();
    assert!(Arc::ptr_eq(&memo, &snapshot.clone().memo::<Memo>()));
    assert!(Arc::ptr_eq(&memo, &snapshot.clone().with_catalog_publication(None).memo::<Memo>()));
    assert!(Arc::ptr_eq(&memo, &snapshot.clone().with_system_time_cap(Some(Timestamp(10))).unwrap().memo::<Memo>()));
    assert!(!Arc::ptr_eq(&memo, &snapshot.clone().with_system_time_cap(Some(Timestamp(9))).unwrap().memo::<Memo>()));
    assert!(!Arc::ptr_eq(&memo, &snapshot.with_transaction_segments(transaction, &BTreeMap::new()).unwrap().memo::<Memo>()));
    assert!(!Arc::ptr_eq(&memo, &snapshot.with_system_time_cap(Some(Timestamp(9))).unwrap().memo::<Memo>()));
}
