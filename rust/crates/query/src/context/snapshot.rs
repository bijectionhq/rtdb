use super::{Arc, BTreeMap, BTreeSet, BufferPool, MemoryBudget, MemoryReservation, Result, SystemProviders, Timestamp, invalid};
use crate::snapshot_step::{self, BindingMode, OidStep};
use rtdb_fold_core::temporal::basis::Basis as TemporalBasis;
use rtdb_fold_persisted::read::{AdmittedCut, DatabaseCapture as PersistedDatabaseCapture, Partition, Read, basis_for_window, partition_share::PartitionShare, temporal_basis_for_read};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::typed_columns::{DefinedColumns, ReadDefinitions, may_define};
use rtdb_plan::{Catalog, DroppedTable, QualifiedTable, TableBinding, SystemCatalog, SystemRelationFamily, SystemRelationId};
use {rtdb_value::error::Anomaly, rtdb_storage_encoding::{id::TableRef, logical::LogicalType, ordered::StructFields}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_w39_step;

/// Only an unopened catalog can load tables. Its admission already owns the basis.
#[derive(Clone)]
enum ReadStage {
    /// Replay the tightest requested cap when residency replaces the unloaded snapshot.
    Catalog { admitted: AdmittedCut, reopen_cap: Option<Timestamp> },
    Opened(Option<TemporalBasis>),
}

/// One database as a query reads it.
/// Each partition comes from a [`Read`], and serves the rows its [`PartitionShare`] names: every row, except in a read
/// across shards (SHARD-v1 §4), where each partition serves the rows one shard owns.
#[derive(Clone)]
pub struct DatabaseSnapshot {
    partitions: Vec<Partition>,
    stage: ReadStage,
    pub storage: Arc<BufferPool>,
    scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    scan_source: Arc<dyn rtdb_query_scan::ScanSource>,
    /// The typed definitions at each read's cut. Absent until [`Self::with_definitions`] reads them.
    definitions: Option<Arc<[ReadDefinitions]>>,
}

impl DatabaseSnapshot {
    pub fn new(
        reads: Vec<Read>, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        Self::from_partitions(reads.into_iter().map(Partition::whole).collect(), storage, scan_factory)
    }

    pub(super) fn from_partitions(
        partitions: Vec<Partition>, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let scan_source = scan_factory(&storage);
        let basis = partitions.first().and_then(|part| temporal_basis_for_read(part.read()).ok());
        Self { partitions, stage: ReadStage::Opened(basis), storage, scan_factory, scan_source, definitions: None }
    }

    pub fn from_capture(
        capture: PersistedDatabaseCapture,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let storage = Arc::clone(capture.storage());
        let scan_source = scan_factory(&storage);
        let basis = Some(capture.basis());
        let partitions = vec![Partition::whole(capture.into_read())];
        Self { partitions, stage: ReadStage::Opened(basis), storage, scan_factory, scan_source, definitions: None }
    }

    /// A database the cell admitted and no statement has opened yet: its catalog at the cut, with no table resident,
    /// which each statement replaces by [`AdmittedCut::open`] over exactly the stored tables it scans.
    pub fn admitted(
        admitted: AdmittedCut, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Result<Self> {
        let unloaded = admitted.unloaded(Arc::clone(&storage))?;
        Ok(Self { stage: ReadStage::Catalog { reopen_cap: admitted.cap(), admitted }, ..Self::from_capture(unloaded, scan_factory) })
    }

    /// Reads the definitions of the typed tables at each read's cut. A database that may hold a typed table binds none
    /// without them.
    pub async fn with_definitions(mut self) -> Result<Self> {
        let read = match &self.stage {
            ReadStage::Catalog { admitted, .. } => vec![Box::pin(admitted.typed_definitions(&self.storage)).await?],
            ReadStage::Opened(_) => {
                let mut read = Vec::with_capacity(self.partitions.len());
                for partition in &self.partitions { read.push(Box::pin(partition.read().typed_definitions(&self.storage)).await?); }
                read
            }
        };
        self.definitions = Some(read.into());
        Ok(self)
    }

    fn time_cap(&self) -> Option<Timestamp> { self.snapshots().filter_map(Snapshot::system_time_cap).min() }

    /// Whether the typed table `table` is defined for the first time after the statement's cut, so that it is no table there.
    fn awaits_definition(&self, table: &TableRef) -> bool {
        let cap = self.time_cap();
        let (mut seen, mut reached) = (false, false);
        for read in self.definitions.iter().flat_map(|read| read.iter()) {
            if let Some(now) = read.reaches_definition(table, cap) {
                (seen, reached) = snapshot_step::awaits_definition_step(seen, reached, now);
            }
        }
        snapshot_step::awaits_definition_verdict(seen, reached)
    }

    /// The columns of the typed table `table` at this database's cut, lowered to the time that the statement reads at.
    fn defined_columns(&self, table: &TableRef) -> Result<Arc<DefinedColumns>> {
        if !self.snapshots().any(|snapshot| may_define(snapshot, table)) { return Ok(Arc::default()); }
        let read = self.definitions.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DEFINITIONS_UNREAD, "A typed table was bound before its definitions were read")
        })?;
        let cap = self.time_cap();
        for read in read.iter() {
            let columns = read.of(table, cap)?;
            if !columns.types.is_empty() { return Ok(columns); }
        }
        Ok(Arc::default())
    }

    /// Whether some partition serves less than every row: a read across shards, whose scans keep to each share and
    /// take neither an index's narrowing nor a split into fragments.
    pub fn is_shared(&self) -> bool { self.partitions.iter().any(|part| *part.share() != PartitionShare::Whole) }

    /// The partitions a listing of the database's tables reads: every partition, except across shards (SHARD-v1 §4),
    /// where one shard's state is several partitions, one per share, and is listed once.
    pub fn listed_partitions(&self) -> Vec<&Snapshot> {
        if !self.is_shared() {
            return self.snapshots().collect();
        }
        let mut listed: Vec<&Snapshot> = Vec::with_capacity(self.partitions.len());
        for partition in self.snapshots() {
            if !listed.iter().any(|held| Arc::ptr_eq(held.trie_catalog_ref(), partition.trie_catalog_ref())) {
                listed.push(partition);
            }
        }
        listed
    }

    /// `table`'s OID: at one shard every partition holding it agrees on it; across shards (SHARD-v1 §7) each shard's
    /// catalog numbers its own tables, and the first partition holding it, home's where home holds it, names it.
    fn table_oid(&self, table: &TableRef) -> Result<Option<i32>> {
        let mut oid = None;
        for snapshot in self.snapshots() {
            if !snapshot.contains_table(table) { continue; }
            if self.is_shared() {
                return Ok(snapshot.table_entry(table).map(|entry| entry.oid as i32));
            }
            include_table_oid(&mut oid, snapshot, table)?;
        }
        Ok(oid)
    }

    /// The id of `schema`, which the registry gave with the schema's first table, or a built-in schema's own. Every relation
    /// that names a schema by its id asks here, so one name has one id in one answer. As for [`Self::table_oid`], each shard
    /// numbers its own schemas, and the first partition that holds the schema names it.
    fn schema_oid(&self, schema: &str) -> Result<i32> {
        if let Some(built_in) = rtdb_catalog::built_in_schema(schema) { return Ok(built_in.oid() as i32); }
        let mut held = None;
        for oid in self.snapshots().filter_map(|snapshot| snapshot.table_catalog().schema_oid(schema)) {
            match snapshot_step::merge_partition_oid(held, oid as i32, self.is_shared()) {
                OidStep::ReturnImmediate(found) => return Ok(found),
                OidStep::Accept(found) => held = Some(found),
                OidStep::Conflict => return Err(Anomaly::from_code(crate::errors::PARTITION_TABLE_OID, "Partition catalogs disagree on schema OID")),
            }
        }
        held.ok_or_else(|| {
            Anomaly::from_code(crate::errors::PARTITION_TABLE_OID, format!("No partition catalog gives schema {schema} an OID"))
        })
    }

    pub fn from_read(
        read: Read, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        Self::new(vec![read], storage, scan_factory)
    }

    /// Narrows to one of this database's admitted partitions, preserving its share.
    /// Two shares can borrow the same snapshot, so name the partition itself.
    pub fn narrowed_to(&self, partition: &Partition) -> Option<Self> {
        let partition = self.partitions.iter().find(|held| std::ptr::eq(*held, partition))?;
        Some(Self { partitions: vec![partition.clone()],
            stage: ReadStage::Opened(self.basis()), storage: Arc::clone(&self.storage), scan_factory: self.scan_factory, scan_source: Arc::clone(&self.scan_source), definitions: self.definitions.clone() })
    }

    /// A database with no partition, which holds no table.
    pub fn without_partitions(
        storage: Arc<BufferPool>, scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        Self::new(Vec::new(), storage, scan_factory)
    }

    pub(crate) fn source_for(&self, storage: &Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource> {
        if Arc::ptr_eq(&self.storage, storage) { return Arc::clone(&self.scan_source); }
        (self.scan_factory)(storage)
    }

    pub(crate) fn replace_storage(&mut self, storage: Arc<BufferPool>) {
        self.scan_source = self.source_for(&storage);
        self.storage = storage;
    }

    /// Each admitted read with the share of rows it serves.
    pub fn partitions(&self) -> &[Partition] { &self.partitions }

    pub(crate) fn index_declarations(&self) -> impl Iterator<Item = rtdb_schema_vocab::index_declaration::IndexDeclaration> + '_ {
        self.partitions().iter().flat_map(Partition::index_declarations)
    }

    pub(crate) fn snapshots(&self) -> impl ExactSizeIterator<Item = &Snapshot> + Clone {
        self.partitions.iter().map(Partition::snapshot)
    }

    /// This database with the stored `tables` one statement scans opened from its admitted read, at the admitted cut
    /// and with every partition's share; `None` where its partitions were opened before the context was built.
    pub(super) async fn opened(&self, tables: &[TableRef]) -> Result<Option<Self>> {
        let ReadStage::Catalog { admitted, reopen_cap } = &self.stage else { return Ok(None) };
        let capture = admitted.open(tables, Arc::clone(&self.storage)).await?;
        let mut opened = Self::from_capture(capture, self.scan_factory);
        opened.cap_partitions(*reopen_cap)?;
        opened.definitions = self.definitions.clone();
        Ok(Some(opened))
    }

    pub(super) fn is_opened(&self) -> bool {
        matches!(self.stage, ReadStage::Opened(_))
    }

    pub fn basis(&self) -> Option<TemporalBasis> {
        match &self.stage {
            ReadStage::Catalog { admitted, .. } => Some(admitted.basis()),
            ReadStage::Opened(basis) => *basis,
        }
    }

    pub fn system_limit(&self, cap: Option<Timestamp>) -> Option<Timestamp> {
        self.basis().and_then(|basis| basis.system_limit(cap))
    }

    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<Option<TemporalBasis>> {
        self.basis()
            .map(|basis| basis_for_window(basis, exclusive_cap))
            .transpose()
    }

    pub(super) fn cap_partitions(&mut self, cap: Option<Timestamp>) -> Result<()> {
        let Some(cap) = cap else { return Ok(()); };
        let shared = self.is_shared();
        if let ReadStage::Catalog { reopen_cap, .. } = &mut self.stage {
            *reopen_cap = Some(reopen_cap.map_or(cap, |held| held.min(cap)));
        }
        for partition in &mut self.partitions {
            let snapshot = partition.snapshot();
            let effective = snapshot.tx_basis().map(|head| {
                let next = snapshot.system_time_cap().unwrap_or(head.system_time).min(cap);
                if shared { next.min(head.system_time) } else { next }
            });
            *partition = partition.clone().with_system_time_cap(effective)?;
        }
        Ok(())
    }

    /// The iids of `table` in this database, which every partition derives under the same lineage key.
    pub fn iids(&self, table: &TableRef) -> Result<rtdb_storage_encoding::id::TableIids> {
        self.snapshots().next()
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_PARTITION, "A database snapshot has no partition to derive iids under"))?
            .id_iids(table)
    }

    /// How `table`'s rows are found from the `_id` and locality value a read binds (SHARD-v1 §7), which every partition
    /// derives under the same lineage key and placement class.
    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_storage_encoding::id::RowIids> {
        self.snapshots().next()
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_PARTITION, "A database snapshot has no partition to derive iids under"))?
            .row_iids(table)
    }

    /// The seeds this database's meta-file blooms are hashed under, which every partition shares with its lineage.
    pub fn stats_seed(&self) -> Result<rtdb_storage_encoding::id::StatsSeed> {
        self.snapshots().next().map(Snapshot::stats_seed)
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_PARTITION, "A database snapshot has no partition to seed its statistics"))
    }
}

#[derive(Clone)]
pub struct CatalogSnapshot {
    pub(crate) default_database: String,
    pub(super) databases: Arc<BTreeMap<String, DatabaseSnapshot>>,
    transaction_scoped: bool,
    pub(super) restricts_schema: bool,
    /// Whether the connection that reads may also write the default database.
    writes: bool,
    pub(crate) system_providers: SystemProviders,
    pub(crate) fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    pub(crate) fragment_origin: Option<rtdb_query_scan::FragmentOrigin>,
    pub(super) read_view: Arc<std::sync::OnceLock<Arc<rtdb_blob::HeldView>>>,
    externals: Arc<crate::ExternalCatalogs>,
}

/// Identity of the captured database map, whose partitions provide row counts and sketches.
/// A weak handle prevents address reuse without retaining a read or its files.
/// Replacing a database through `Arc::make_mut` detaches the handle even with a sole reader.
pub(crate) struct DatabaseSnapshotIdentity {
    databases: std::sync::Weak<BTreeMap<String, DatabaseSnapshot>>,
    restricts_schema: bool,
}

impl DatabaseSnapshotIdentity {
    pub(crate) fn matches(&self, catalog: &CatalogSnapshot) -> bool {
        std::ptr::eq(self.databases.as_ptr(), Arc::as_ptr(&catalog.databases))
    }

    /// Stored table types also depend on whether a reader sees only the declared schema.
    /// System and external bindings have different inputs and cannot use this comparison.
    pub(crate) fn matches_stored_bindings(&self, catalog: &CatalogSnapshot) -> bool {
        snapshot_w39_step::reusable_bindings(self.matches(catalog), self.restricts_schema, catalog.restricts_schema)
    }
}

#[test]
fn stored_bindings_follow_schema_visibility_and_snapshot_replacement() {
    let database = crate::context::MemoryDatabase::default();
    let snapshot = database.snapshot(rtdb_effects::system::monotonic());
    let mut catalog = CatalogSnapshot::new("db", BTreeMap::from([("db".into(), snapshot)])).unwrap();
    let identity = catalog.database_snapshot_identity();
    assert!(identity.matches_stored_bindings(&catalog.clone()));
    catalog.restricts_schema = true;
    assert!(identity.matches(&catalog));
    assert!(!identity.matches_stored_bindings(&catalog));
    catalog.restricts_schema = false;
    *catalog.database_mut("db").unwrap() = database.snapshot(rtdb_effects::system::monotonic());
    assert!(!identity.matches_stored_bindings(&catalog));
}

impl CatalogSnapshot {
    pub(crate) fn database_snapshot_identity(&self) -> DatabaseSnapshotIdentity {
        DatabaseSnapshotIdentity { databases: Arc::downgrade(&self.databases), restricts_schema: self.restricts_schema }
    }

    /// A committed read of `databases`, `default_database` among them.
    pub fn new(default_database: impl Into<String>, databases: BTreeMap<String, DatabaseSnapshot>) -> Result<Self> {
        let default_database = default_database.into();
        if !databases.contains_key(&default_database) { return Err(invalid(crate::errors::MISSING_DEFAULT_DATABASE, "Default database has no pinned snapshot")); }
        Ok(Self::holding(default_database, databases, false))
    }

    /// An overlaid read: exactly one database, read with a writer suffix or a transaction's own writes, which
    /// `capture` holds by construction (Pass J §3.1).
    pub fn overlaid(capture: &crate::OverlaidCapture, scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>) -> Self {
        let database = DatabaseSnapshot::from_capture(capture.capture().clone(), scan_factory);
        Self::holding(capture.database().to_owned(), BTreeMap::from([(capture.database().to_owned(), database)]), true)
    }

    /// Reads the typed definitions of every database held.
    pub async fn with_definitions(mut self) -> Result<Self> {
        let mut databases = BTreeMap::new();
        for (name, database) in self.databases.iter() {
            databases.insert(name.clone(), database.clone().with_definitions().await?);
        }
        self.databases = Arc::new(databases);
        Ok(self)
    }

    fn holding(default_database: String, databases: BTreeMap<String, DatabaseSnapshot>, transaction_scoped: bool) -> Self {
        Self { default_database, databases: Arc::new(databases), transaction_scoped, restricts_schema: false, writes: false, system_providers: SystemProviders::default(), fragmenter: None, fragment_origin: None, read_view: Arc::default(), externals: Arc::default() }
    }

    /// This catalog as a connection sees it that may write the default database, if `writes`.
    pub fn with_writes(mut self, writes: bool) -> Self {
        self.writes = writes;
        self
    }

    pub fn with_system_providers(mut self, providers: SystemProviders) -> Self {
        self.system_providers = providers;
        self
    }
    /// This catalog with the external tables that its statement binds and reads.
    pub fn with_externals(mut self, externals: Arc<crate::ExternalCatalogs>) -> Self {
        self.externals = externals;
        self
    }

    /// The external tables that the reader sees. An external row has no label to judge, so a reader whose rows are
    /// restricted sees none, and neither does a read whose answer can decide a write.
    pub(crate) fn externals(&self) -> Option<&crate::ExternalCatalogs> {
        snapshot_w39_step::sees_externals(self.restricts_schema, self.transaction_scoped).then_some(self.externals.as_ref())
    }

    /// The external tables of the catalog `name`, which no database of the read has.
    fn externals_in(&self, name: &str) -> Option<&crate::ExternalCatalogs> {
        self.externals().filter(|externals| snapshot_w39_step::names_external(self.databases.contains_key(name), externals.holds(name)))
    }

    /// Splits this catalog's scans into fragments wherever `fragmenter` asks.
    pub fn with_fragmenter(mut self, fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>, origin: Option<rtdb_query_scan::FragmentOrigin>) -> Self {
        self.fragmenter = fragmenter;
        self.fragment_origin = origin;
        self
    }
    #[allow(clippy::indexing_slicing, reason = "`new` refuses a default database that is not held, `overlaid` holds it alone, and none is ever removed.")]
    pub(crate) fn scratch_store(&self) -> &rtdb_unit_store::unit_store::UnitStore {
        self.databases[&self.default_database].storage.object_store()
    }

    #[allow(clippy::indexing_slicing, reason = "The catalog holds its default database by construction.")]
    pub(crate) fn monotonic(&self) -> &Arc<dyn bijection_effects::Monotonic> {
        self.databases[&self.default_database].storage.monotonic()
    }
    pub(crate) fn database_snapshots(&self) -> impl Iterator<Item = (&String, &DatabaseSnapshot)> {
        self.databases.iter()
    }
    pub(crate) fn database_snapshots_mut(&mut self) -> impl Iterator<Item = (&String, &mut DatabaseSnapshot)> {
        Arc::make_mut(&mut self.databases).iter_mut()
    }
    pub(crate) fn database_mut(&mut self, name: &str) -> Option<&mut DatabaseSnapshot> {
        Arc::make_mut(&mut self.databases).get_mut(name)
    }
    #[cfg(test)]
    pub(crate) fn shares_database_snapshots(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.databases, &other.databases)
    }
    /// Checks the placement that authorized the captured or reconstructed catalog.
    pub fn belongs_to_storage(&self, database: &str, current: &Arc<BufferPool>) -> Result<bool> {
        let captured = self.database(database)?;
        Ok(captured.storage.same_pool(current))
    }

    pub(crate) fn bind_read_context(&mut self, slot: rtdb_blob::ReadContextSlot) {
        let source = rtdb_blob::ReadContextSource::dynamic(slot);
        for (_, database) in self.database_snapshots_mut() {
            let bound = database.storage.with_read_context_source(source.clone());
            database.replace_storage(bound);
        }
    }

    /// The storage of each database, held as one view until the last delivery that shares it.
    pub(crate) fn held_view(&self) -> Arc<rtdb_blob::HeldView> {
        Arc::clone(self.read_view.get_or_init(|| {
            let owners: Vec<_> = self.databases.values().map(|database| Arc::clone(&database.storage)).collect();
            rtdb_blob::HeldView::new(Arc::new(owners))
        }))
    }
    pub fn database_names(&self) -> impl Iterator<Item = &str> { self.databases.keys().map(String::as_str) }

    /// Lists visible table identities in schema and table order under a name-only reservation.
    pub fn table_names_reserved(&self, database: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_observe::CatalogRows<TableRef>> {
        let overflow = || invalid(crate::errors::CATALOG_SIZE, "Table identities exceed addressable memory");
        let bytes = self.table_name_sources(database)?.try_fold(snapshot_step::TABLE_NAME_BASE_BYTES, |bytes, (schema, table)| {
            snapshot_step::table_name_entry_bytes(bytes, schema.len(), table.len()).ok_or_else(overflow)
        })?;
        let reservation = memory.reserve(bytes)?;
        let names = self.table_name_sources(database)?.collect::<BTreeSet<_>>();
        let rows = names.into_iter().map(|(schema, table)| TableRef::new(schema, table)).collect();
        Ok(rtdb_observe::CatalogRows::new(rows, reservation))
    }

    fn table_name_sources<'a>(&'a self, database: &'a str) -> Result<impl Iterator<Item = (&'a str, &'a str)>> {
        let snapshot = self.database(database)?;
        let stored = snapshot.snapshots().flat_map(Snapshot::table_names)
            .filter(move |name| permits_stored_relation(name) && !self.declared_schema_only(snapshot, name) && !snapshot.awaits_definition(name))
            .map(|name| (name.schema.as_str(), name.table.as_str()));
        let system_catalog = SystemCatalog::rtdb();
        let system = system_catalog.entries().iter()
            .filter(|spec| self.permits_system_family(spec.family) && authorization_catalog_is_available(spec.id))
            .map(|spec| -> (&'a str, &'a str) { spec.name() });
        Ok(stored.chain(system))
    }

    /// Funds the logical field tree and join scratch for just this table.
    pub fn table_binding_reserved(&self, name: &QualifiedTable, memory: &Arc<MemoryBudget>) -> Result<Option<(TableBinding, Arc<MemoryReservation>)>> {
        if !self.permits_table(name) { return Ok(None); }
        self.binding_reserved(&name.database, &name.table, memory)
    }

    pub(crate) fn binding_reserved(&self, database: &str, table: &TableRef, memory: &Arc<MemoryBudget>) -> Result<Option<(TableBinding, Arc<MemoryReservation>)>> {
        let snapshot = self.database(database)?;
        let overflow = || invalid(crate::errors::CATALOG_SIZE, "Table metadata allocation exceeds addressable memory");
        let base = snapshot_step::binding_base_bytes(database.len(), table.schema.len(), table.table.len()).ok_or_else(overflow)?;
        let system_catalog = SystemCatalog::rtdb();
        let bytes = if let Some(spec) = system_catalog.lookup(table) {
            self.require_system_relation(spec.id)?;
            base.checked_add(spec.allocation_bound(database)?).ok_or_else(overflow)?
        } else {
            self.stored_binding_bytes(snapshot, database, table, base)?
        };
        let reservation = memory.reserve(bytes)?;
        Ok(self.binding(database, table)?.map(|binding| (binding, reservation)))
    }

    fn stored_binding_bytes(&self, snapshot: &DatabaseSnapshot, database: &str, table: &TableRef, base: usize) -> Result<usize> {
        let overflow = || invalid(crate::errors::CATALOG_SIZE, "Table metadata allocation exceeds addressable memory");
        let declarations_only = self.declared_schema_only(snapshot, table);
        let bytes = snapshot.snapshots().filter(|part| part.contains_table(table)).try_fold(base, |bytes, part| {
            let schema = if declarations_only {
                part.declared_table_schema_allocation_bound(database, table)?
            } else {
                part.table_schema_allocation_bound(database, table)?
            };
            bytes.checked_add(schema).ok_or_else(overflow)
        })?;
        if declarations_only { return Ok(bytes); }
        defined_columns_bytes(snapshot.defined_columns(table)?.as_ref(), bytes)
    }

    pub(crate) fn catalog_table_oid(&self, database: &str, table: &TableRef) -> Result<Option<i32>> {
        if SystemCatalog::rtdb().lookup(table).is_some() { return Ok(None); }
        self.database(database)?.table_oid(table)
    }

    pub(crate) fn catalog_schema_oid(&self, database: &str, schema: &str) -> Result<i32> {
        self.database(database)?.schema_oid(schema)
    }

    pub fn database(&self, name: &str) -> Result<&DatabaseSnapshot> {
        self.databases.get(name).ok_or_else(|| Anomaly::from_code(rtdb_plan::errors::UNKNOWN_DB, format!("Unknown database: {name}")))
    }
    pub(crate) fn permits_table(&self, name: &QualifiedTable) -> bool {
        permits_stored_relation(&name.table)
    }

    fn declared_schema_only(&self, database: &DatabaseSnapshot, table: &TableRef) -> bool {
        let has_label = database.snapshots().any(|snapshot| snapshot.label_column(table).is_some());
        snapshot_step::declared_schema_restricted(self.restricts_schema, has_label)
    }

    /// A restricted reader's catalog relations project only what it can bind; inventories derived from stored rows stay closed.
    fn permits_system_family(&self, family: SystemRelationFamily) -> bool {
        let is_inventory = matches!(family, SystemRelationFamily::StorageInventory | SystemRelationFamily::LiveInventory);
        snapshot_step::system_family_permitted(self.restricts_schema, is_inventory)
    }

    /// Whether relation discovery discloses `table`'s identity: a restricted reader is never shown a governed table.
    pub(crate) fn discloses_table(&self, database: &str, table: &TableRef) -> Result<bool> {
        Ok(!self.declared_schema_only(self.database(database)?, table))
    }

    /// Whether the metric relations sample telemetry for this reader.
    /// Every sample aggregates allocation and work over rows a restricted reader cannot see, so its projection is empty.
    pub(crate) fn samples_metrics(&self) -> bool {
        !self.restricts_schema
    }

    pub(crate) fn require_system_relation(&self, id: SystemRelationId) -> Result<()> {
        if !authorization_catalog_is_available(id) {
            return Err(authorization_catalog_unavailable());
        }
        if self.permits_system_family(id.family()) { return Ok(()); }
        Err(Anomaly::from_code(
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(),
            "Storage and live inventory system relations require unrestricted row visibility",
        ))
    }

    fn binding(&self, database: &str, table: &TableRef) -> Result<Option<TableBinding>> {
        let name = QualifiedTable { database: database.to_owned(), table: table.clone() };
        if !self.permits_table(&name) { return Ok(None); }
        let mut binding = TableBinding::new(name, None, Default::default());
        if let Some(id) = binding.source().system_id() {
            self.require_system_relation(id)?;
            return Ok(Some(SystemCatalog::rtdb().binding(database, id)));
        }
        let snapshot = self.database(database)?;
        let contains = snapshot.snapshots().any(|part| part.contains_table(table));
        let mode = snapshot_step::stored_binding_mode(contains, snapshot.awaits_definition(table), self.declared_schema_only(snapshot, table));
        self.bind_stored(snapshot, table, binding, mode)
    }

    fn bind_stored(&self, snapshot: &DatabaseSnapshot, table: &TableRef, mut binding: TableBinding, mode: BindingMode) -> Result<Option<TableBinding>> {
        if mode == BindingMode::Absent { return Ok(None); }
        let declarations_only = mode == BindingMode::DeclarationsOnly;
        binding.oid = snapshot.table_oid(table)?;
        binding.columns = merged_snapshot_columns(snapshot, table, declarations_only);
        // A reader who may see only the declarations sees none of the table's values.
        if declarations_only { return Ok(Some(binding)); }
        let defined = snapshot.defined_columns(table)?;
        binding.columns = columns_at(binding.columns, &defined.types);
        let dropped = DroppedTable { before: defined.generation, retyped: defined.retyped.clone() };
        Ok(Some(binding.with_backfills(&defined.backfills).following(dropped)))
    }
}

impl Catalog for CatalogSnapshot {
    fn default_database(&self) -> &str { &self.default_database }
    fn databases(&self) -> BTreeSet<String> {
        let externals = self.externals().into_iter().flat_map(crate::ExternalCatalogs::names);
        self.databases.keys().chain(externals).cloned().collect()
    }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        match self.externals_in(&name.database) {
            Some(externals) => Ok(externals.binding(&name.database, &name.table)),
            None => self.binding(&name.database, &name.table),
        }
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if let Some(externals) = self.externals_in(database) { return Ok(externals.bindings(database)); }
        let names = self.table_name_sources(database)?.collect::<BTreeSet<_>>();
        names.into_iter().map(|(schema, table)| {
            self.binding(database, &TableRef::new(schema, table))?.ok_or_else(|| invalid(crate::errors::MISSING_TABLE, "Enumerated table has no binding"))
        }).collect()
    }
    fn transaction_scoped(&self) -> bool { self.transaction_scoped }
}

fn defined_columns_bytes(defined: &DefinedColumns, mut bytes: usize) -> Result<usize> {
    let overflow = || invalid(crate::errors::CATALOG_SIZE, "Table metadata allocation exceeds addressable memory");
    for (name, ty) in &defined.types {
        bytes = snapshot_step::defined_type_entry_bytes(bytes, name.len(), ty.retained_bytes()?).ok_or_else(overflow)?;
    }
    for (name, backfill) in &defined.backfills {
        bytes = snapshot_step::defined_backfill_entry_bytes(bytes, name.len(), backfill.value.retained_bytes()?).ok_or_else(overflow)?;
    }
    Ok(bytes)
}

fn merged_snapshot_columns(database: &DatabaseSnapshot, table: &TableRef, declarations_only: bool) -> StructFields<LogicalType> {
    let mut columns: Option<StructFields<LogicalType>> = None;
    for snapshot in database.snapshots().filter(|snapshot| snapshot.contains_table(table)) {
        if declarations_only {
            rtdb_schema_vocab::relation_types::add_declarations(columns.get_or_insert_with(StructFields::new), &snapshot.declared_columns(table));
        } else {
            let next = snapshot.column_types(table);
            columns = Some(match columns { Some(previous) => rtdb_schema_vocab::relation_types::merge_column_types(&previous, &next), None => next });
        }
    }
    columns.unwrap_or_default()
}

/// The columns of a table whose definition at the read's cut gives the types `defined`, where the head has stored `stored`.
/// A required column is not nullable, also where a later definition let a row leave it out.
/// A column that only a later definition has is left out, so the answer at a cut stays the same. A name that an earlier
/// table stored with another type keeps both types. A table without a definition has the columns that were stored.
fn columns_at(mut stored: StructFields<LogicalType>, defined: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    if defined.is_empty() { return stored; }
    stored.retain(|name, _| snapshot_step::column_retained_at_cut(defined.contains_key(name), rtdb_schema_vocab::SystemColumn::from_name(name).is_some()));
    for (name, ty) in defined {
        let held = stored.get(name).map_or_else(|| ty.clone(), |held| ty.join(held));
        let ty = if ty.nullable() { held } else { rtdb_lang::types::coalesce_type([held, ty.clone()]) };
        stored.insert(name.clone(), ty);
    }
    stored.sort_unstable_keys();
    stored
}

#[test]
fn a_definition_leaves_out_later_columns_and_fixes_the_types_of_its_own() {
    use rtdb_storage_encoding::logical::ScalarType;
    let (int, text) = (LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8));
    let named = |columns: &[(&str, &LogicalType)]| -> StructFields<LogicalType> {
        columns.iter().map(|(name, ty)| ((*name).to_owned(), (*ty).clone())).collect()
    };
    let maybe = int.clone().maybe();
    let defined = named(&[("n", &int), ("soft", &maybe), ("unwritten", &maybe)]);
    let stored = named(&[("_rtdb_written_basis", &text), ("later", &text), ("n", &int), ("soft", &int)]);
    let shown = columns_at(stored.clone(), &defined);
    assert_eq!(shown, named(&[("_rtdb_written_basis", &text), ("n", &int), ("soft", &maybe), ("unwritten", &maybe)]));
    assert_eq!(shown.keys().collect::<Vec<_>>(), ["_rtdb_written_basis", "n", "soft", "unwritten"]);
    assert_eq!(columns_at(stored.clone(), &StructFields::new()), stored);
    let required = named(&[("n", &int)]);
    assert_eq!(columns_at(named(&[("n", &text)]), &required)["n"], int.join(&text));
    assert_eq!(columns_at(named(&[("n", &maybe)]), &required)["n"], int, "a later definition relaxed it");
}

fn permits_stored_relation(table: &TableRef) -> bool {
    snapshot_step::stored_relation_permitted(
        TableRef::retired_owned_schema(&table.schema),
        rtdb_index::generation::is_router_table(table),
        table.schema == "xt" && table.table == "role_membership",
    )
}

fn authorization_catalog_is_available(id: SystemRelationId) -> bool {
    !matches!(id, SystemRelationId::PgUser | SystemRelationId::PgRoles)
}

pub(crate) fn authorization_catalog_unavailable() -> Anomaly {
    use rtdb_value::error::{Kind, UnsupportedKind};
    Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(), "This authorization catalog is unavailable")
        .with_context("feature", "authorization-catalog".into())
}

#[test]
fn router_internal_rows_are_outside_the_sql_relation_catalog() {
    use rtdb_index::generation::{router_generations_table, router_models_table};

    assert!(!permits_stored_relation(&router_generations_table()));
    assert!(!permits_stored_relation(&router_models_table()));
    assert!(permits_stored_relation(&TableRef::new("app", "index_router_models")));
}

fn include_table_oid(oid: &mut Option<i32>, snapshot: &Snapshot, table: &TableRef) -> Result<()> {
    if let Some(entry) = snapshot.table_entry(table) {
        match snapshot_step::merge_partition_oid(*oid, entry.oid as i32, false) {
            OidStep::Accept(next) | OidStep::ReturnImmediate(next) => *oid = Some(next),
            OidStep::Conflict => return Err(Anomaly::from_code(crate::errors::PARTITION_TABLE_OID, "Partition catalogs disagree on table OID")),
        }
    }
    Ok(())
}

impl CatalogSnapshot {
    /// Whether the connection may write `database`. It was admitted to write the default one alone.
    fn writes_in(&self, database: &str) -> bool { self.writes && database == self.default_database }

    /// Whether `database` lists `table` among the relations `table_name_sources` enumerates.
    fn lists_relation(&self, _database: &str, snapshot: &DatabaseSnapshot, table: &TableRef) -> bool {
        match SystemCatalog::rtdb().lookup(table) {
            Some(spec) => snapshot_step::relation_listed_decision(
                true, self.permits_system_family(spec.family), authorization_catalog_is_available(spec.id),
                false, false, false, false,
            ),
            None => snapshot_step::relation_listed_decision(
                false, false, false,
                permits_stored_relation(table), self.declared_schema_only(snapshot, table),
                snapshot.awaits_definition(table), snapshot.snapshots().any(|partition| partition.contains_table(table)),
            ),
        }
    }

    /// The pg_catalog OID of a relation `database` lists.
    fn relation_oid_in(snapshot: &DatabaseSnapshot, table: &TableRef) -> Result<i32> {
        let mut oid = None;
        if SystemCatalog::rtdb().lookup(table).is_none() {
            for partition in snapshot.snapshots() {
                if partition.contains_table(table) { include_table_oid(&mut oid, partition, table)?; }
            }
        }
        Ok(rtdb_lang::pg_catalog::table_oid(oid, table))
    }
}

impl rtdb_lang::PgCatalogLookup for CatalogSnapshot {
    fn relations(&self, allocation: &rtdb_budget::allocation::AllocationScope, visit: &mut dyn FnMut(i32, &TableRef) -> Result<()>) -> Result<()> {
        for (name, database) in self.database_snapshots() {
            let mut bytes = SystemCatalog::rtdb().allocation_bound(name)?;
            for partition in database.snapshots() { bytes = bytes.checked_add(partition.schema_allocation_bound(name)?).ok_or_else(|| invalid(crate::errors::CATALOG_SIZE, "Relation lookup exceeds addressable memory"))?; }
            allocation.reserve(bytes)?;
            for table in self.tables(name)? { visit(rtdb_lang::pg_catalog::table_oid(table.oid, &table.name.table), &table.name.table)?; }
        }
        Ok(())
    }

    // Both lookups read the catalog's current snapshots on each call, as the enumeration does; a later database's
    // relation of the same identity answers over an earlier one's.
    fn relation_name(&self, oid: i32, allocation: &rtdb_budget::allocation::AllocationScope) -> Result<Option<String>> {
        let mut found = None;
        for (database, snapshot) in self.database_snapshots() {
            for (schema, table) in self.table_name_sources(database)? {
                let table = TableRef::new(schema, table);
                if Self::relation_oid_in(snapshot, &table)? == oid { found = Some(table); }
            }
        }
        found.map(|table| rtdb_lang::format_relation_name(&table, allocation)).transpose()
    }

    fn relation_oid(&self, schema: Option<&str>, table: &str, allocation: &rtdb_budget::allocation::AllocationScope) -> Result<Option<i32>> {
        let find = |schema: &str| -> Result<Option<i32>> {
            allocation.reserve(snapshot_step::relation_oid_lookup_bytes(schema.len(), table.len()))?;
            let table = TableRef::new(schema, table);
            let mut found = None;
            for (database, snapshot) in self.database_snapshots() {
                if self.lists_relation(database, snapshot, &table) { found = Some(Self::relation_oid_in(snapshot, &table)?); }
            }
            Ok(found)
        };
        match schema {
            Some(schema) => find(schema),
            None => Ok(match find("pg_catalog")? { Some(oid) => Some(oid), None => find("public")? }),
        }
    }

    fn writes_relation(&self, oid: i32) -> Result<Option<bool>> {
        let mut found = None;
        for (database, snapshot) in self.database_snapshots() {
            for (schema, table) in self.table_name_sources(database)? {
                let table = TableRef::new(schema, table);
                if Self::relation_oid_in(snapshot, &table)? == oid {
                    found = Some(snapshot_step::relation_writable(
                        self.writes_in(database), SystemCatalog::rtdb().lookup(&table).is_some(), rtdb_domain::typed_tables::untyped_may_write(&table),
                    ));
                }
            }
        }
        Ok(found)
    }

    // The schemas are those of `pg_namespace`.
    fn writes_schema(&self, schema: rtdb_lang::SchemaName<'_>) -> Result<Option<bool>> {
        let system = SystemCatalog::rtdb().schemas();
        let mut found = None;
        for (database, snapshot) in self.database_snapshots() {
            let shown = self.table_name_sources(database)?.map(|(schema, _)| schema);
            for name in system.iter().copied().chain(["public"]).chain(shown) {
                let asked = match schema {
                    rtdb_lang::SchemaName::Name(asked) => asked == name,
                    rtdb_lang::SchemaName::Oid(oid) => snapshot.schema_oid(name)? == oid,
                };
                if asked {
                    found = Some(snapshot_step::relation_writable(
                        self.writes_in(database), system.contains(name), rtdb_domain::typed_tables::untyped_may_write(&TableRef::new(name, "")),
                    ));
                }
            }
        }
        Ok(found)
    }
}
