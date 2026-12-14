use rtdb_query_operators::expression_execution::{ExpressionContext, ExpressionExecution, ExpressionInputs, OuterInput, OuterRows, outer_bindings_size};
use rtdb_query_operators::spill::{SpillFile, SpillReader, SpillRegion};
use rtdb_eval::parameters::{ArrowBinding, OverlayValue, ParameterTypes};
use rtdb_value::ordered::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use rtdb_fold_core::temporal::basis::Basis as TemporalBasis;
use rtdb_fold_persisted::read::{AdmittedRead, DatabaseCapture as PersistedDatabaseCapture, Partition, Read, basis_for_window, partition_share::PartitionShare, temporal_basis_for_read};
use rtdb_query_operators::RuntimeSchema;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Catalog, QualifiedTable, TableBinding, SystemCatalog, SystemRelationFamily, SystemRelationId};
use rtdb_unit_store::cache::BufferPool;
use rtdb_delivery::{delivery::PlaintextDelivery, delivery::PlaintextView};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, logical::LogicalType, timestamp::Timestamp, value::Value};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::invalid;

/// One database as a query reads it.
/// Each partition comes from a [`Read`], and serves the rows its [`PartitionShare`] names: every row, except in a read
/// across shards (SHARD-v1 §4), where each partition serves the rows one shard owns.
#[derive(Clone)]
pub struct DatabaseSnapshot {
    partitions: Vec<Partition>,
    basis: Option<TemporalBasis>,
    system_time_cap: Option<Timestamp>,
    pub storage: Arc<BufferPool>,
    scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    scan_source: Arc<dyn rtdb_query_scan::ScanSource>,
    /// The cell-admitted read each statement opens its own stored tables from (Pass J §3.1 stage 4); `None` where
    /// the partitions were opened before the context was built.
    admitted: Option<AdmittedRead>,
}

impl DatabaseSnapshot {
    pub fn new(
        reads: Vec<Read>, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let scan_source = scan_factory(&storage);
        let basis = reads.first().and_then(|read| temporal_basis_for_read(read).ok());
        let partitions = reads.into_iter().map(Partition::whole).collect();
        Self { partitions, basis, storage, scan_factory, scan_source, system_time_cap: None, admitted: None }
    }

    pub fn from_capture(
        capture: PersistedDatabaseCapture,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let storage = Arc::clone(capture.storage());
        let scan_source = scan_factory(&storage);
        let basis = Some(capture.basis());
        let partitions = capture.partitions().iter().cloned().collect();
        Self { partitions, basis, storage, scan_factory, scan_source, system_time_cap: capture.cap(), admitted: None }
    }

    /// A database the cell admitted and no statement has opened yet: its catalog at the cut, with no table resident,
    /// which each statement replaces by [`AdmittedRead::open`] over exactly the stored tables it scans.
    pub fn admitted(
        admitted: AdmittedRead, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Result<Self> {
        let unloaded = admitted.unloaded(Arc::clone(&storage))?;
        Ok(Self { admitted: Some(admitted), ..Self::from_capture(unloaded, scan_factory) })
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
            basis: self.basis, storage: Arc::clone(&self.storage), scan_factory: self.scan_factory, scan_source: Arc::clone(&self.scan_source),
            system_time_cap: self.system_time_cap, admitted: None })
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

    pub(crate) fn index_declarations(&self) -> impl Iterator<Item = rtdb_format::derived::IndexDeclaration> + '_ {
        self.partitions().iter().flat_map(Partition::index_declarations)
    }

    pub(crate) fn snapshots(&self) -> impl ExactSizeIterator<Item = &Snapshot> + Clone {
        self.partitions.iter().map(Partition::snapshot)
    }

    /// This database with the stored `tables` one statement scans opened from its admitted read, at the admitted cut
    /// and with every partition's share; `None` where its partitions were opened before the context was built.
    async fn opened(&self, tables: &[TableRef]) -> Result<Option<Self>> {
        let Some(admitted) = &self.admitted else { return Ok(None) };
        let capture = admitted.open(tables, Arc::clone(&self.storage)).await?;
        let mut opened = Self::from_capture(capture, self.scan_factory);
        opened.cap_partitions(self.system_time_cap)?;
        Ok(Some(opened))
    }

    pub fn basis(&self) -> Option<TemporalBasis> {
        self.basis
    }

    pub fn system_limit(&self, cap: Option<Timestamp>) -> Option<Timestamp> {
        self.basis
            .and_then(TemporalBasis::cut)
            .map(|cut| cap.map_or(cut, |cap| cap.min(cut)))
    }

    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<Option<TemporalBasis>> {
        self.basis
            .map(|basis| basis_for_window(basis, exclusive_cap))
            .transpose()
    }

    pub(crate) fn partition_system_limit(&self, partition: &Partition, table: &TableRef) -> Option<Timestamp> {
        let snapshot = partition.snapshot();
        if partition.owner().is_some() && !snapshot.placement(table).is_home() && !snapshot.has_overlays() {
            return partition.cut().recorded_time.map(|cut| self.system_time_cap.map_or(cut, |cap| cap.min(cut)));
        }
        self.system_limit(snapshot.system_time_cap())
    }

    fn cap_partitions(&mut self, cap: Option<Timestamp>) -> Result<()> {
        let Some(cap) = cap else { return Ok(()); };
        let shared = self.is_shared();
        self.system_time_cap = Some(self.system_time_cap.map_or(cap, |held| held.min(cap)));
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
    pub fn iids(&self, table: &TableRef) -> Result<rtdb_value::id::TableIids> {
        self.snapshots().next()
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_PARTITION, "A database snapshot has no partition to derive iids under"))?
            .id_iids(table)
    }

    /// How `table`'s rows are found from the `_id` and locality value a read binds (SHARD-v1 §7), which every partition
    /// derives under the same lineage key and placement class.
    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_value::id::RowIids> {
        self.snapshots().next()
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_PARTITION, "A database snapshot has no partition to derive iids under"))?
            .row_iids(table)
    }

    /// The seeds this database's meta-file blooms are hashed under, which every partition shares with its lineage.
    pub fn stats_seed(&self) -> Result<rtdb_value::id::StatsSeed> {
        self.snapshots().next().map(Snapshot::stats_seed)
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_PARTITION, "A database snapshot has no partition to seed its statistics"))
    }
}

#[derive(Clone)]
pub struct CatalogSnapshot {
    pub(crate) default_database: String,
    databases: Arc<BTreeMap<String, DatabaseSnapshot>>,
    transaction_scoped: bool,
    restricts_schema: bool,
    pub(crate) system_providers: crate::SystemProviders,
    pub(crate) fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    pub(crate) fragment_origin: Option<rtdb_query_scan::FragmentOrigin>,
    read_lease: Option<Arc<rtdb_unit_store::ReadLease>>,
    read_view: Arc<async_lock::OnceCell<Arc<rtdb_unit_store::HeldView>>>,
}

impl CatalogSnapshot {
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

    fn holding(default_database: String, databases: BTreeMap<String, DatabaseSnapshot>, transaction_scoped: bool) -> Self {
        Self { default_database, databases: Arc::new(databases), transaction_scoped, restricts_schema: false, system_providers: crate::SystemProviders::default(), fragmenter: None, fragment_origin: None, read_lease: None, read_view: Arc::default() }
    }

    pub fn from_read_capture(
        capture: &crate::ReadCapture,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Result<Self> {
        let mut catalog = match capture {
            crate::ReadCapture::Committed { capture, .. } => {
                let databases = capture
                    .databases()
                    .map(|(name, db)| (name.to_owned(), DatabaseSnapshot::from_capture(db.clone(), scan_factory)))
                    .collect();
                Self::new(capture.default_database(), databases)?
            }
            crate::ReadCapture::Overlaid { capture, .. } => Self::overlaid(capture, scan_factory),
        };
        // Provider requests for this catalog's files begin only while the capture's lease admits them.
        catalog.read_lease = capture.lease().cloned();
        Ok(catalog)
    }

    pub fn with_system_providers(mut self, providers: crate::SystemProviders) -> Self {
        self.system_providers = providers;
        self
    }
    /// Splits this catalog's scans into fragments wherever `fragmenter` asks.
    pub fn with_fragmenter(mut self, fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>, origin: Option<rtdb_query_scan::FragmentOrigin>) -> Self {
        self.fragmenter = fragmenter;
        self.fragment_origin = origin;
        self
    }
    pub(crate) fn monotonic(&self) -> &Arc<dyn rtdb_effects::Monotonic> {
        self.databases[&self.default_database].storage.monotonic()
    }
    pub fn read_lease(&self) -> Option<Arc<rtdb_unit_store::ReadLease>> {
        self.read_lease.clone()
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
    pub fn require_table_database(&self, name: &QualifiedTable) -> Result<&DatabaseSnapshot> {
        let database = self.database(&name.database)?;
        if !self.permits_table(name) {
            return Err(invalid(crate::errors::SCAN_IID_SCOPE,
                "The held catalog does not admit this table",
            ));
        }
        Ok(database)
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

    pub(crate) fn bind_read_context(&mut self, slot: rtdb_unit_store::ReadContextSlot) {
        let source = rtdb_unit_store::ReadContextSource::dynamic(slot);
        for (_, database) in self.database_snapshots_mut() {
            let bound = database.storage.with_read_context_source(source.clone());
            database.replace_storage(bound);
        }
    }

    pub(crate) async fn held_view(&self) -> Result<Arc<rtdb_unit_store::HeldView>> {
        self.check_view_lease()?;
        self.read_view.get_or_try_init(|| async {
            let owners: Vec<_> = self.databases.values().map(|database| {
                let holds: Vec<_> = database.snapshots().map(Snapshot::delivery_holds).collect();
                (Arc::clone(&database.storage), holds)
            }).collect();
            Ok(rtdb_unit_store::HeldView::new(Arc::new(owners)))
        }).await.map(Arc::clone)
    }
    pub(crate) fn check_view_lease(&self) -> Result<()> {
        if let Some(lease) = self.read_lease() { lease.check()?; }
        Ok(())
    }
    pub fn database_names(&self) -> impl Iterator<Item = &str> { self.databases.keys().map(String::as_str) }

    /// Lists visible table identities in schema and table order under a name-only reservation.
    pub fn table_names_reserved(&self, database: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_observe::CatalogRows<TableRef>> {
        let overflow = || invalid(crate::errors::CATALOG_SIZE, "Table identities exceed addressable memory");
        let bytes = self.table_name_sources(database)?.try_fold(4096usize, |bytes, (schema, table)| {
            bytes.checked_add(schema.len()).and_then(|n| n.checked_add(table.len()))
                .and_then(|n| n.checked_add(512)).ok_or_else(overflow)
        })?;
        let reservation = memory.reserve(bytes)?;
        let names = self.table_name_sources(database)?.collect::<BTreeSet<_>>();
        let rows = names.into_iter().map(|(schema, table)| TableRef::new(schema, table)).collect();
        Ok(rtdb_observe::CatalogRows::new(rows, reservation))
    }

    fn table_name_sources<'a>(&'a self, database: &'a str) -> Result<impl Iterator<Item = (&'a str, &'a str)>> {
        let snapshot = self.database(database)?;
        let stored = snapshot.snapshots().flat_map(Snapshot::table_names)
            .filter(move |name| permits_stored_relation(name) && !self.declared_schema_only(snapshot, name))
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
        let base = [database.len(), table.schema.len(), table.table.len()]
            .into_iter().try_fold(4096usize, |bytes, len| bytes.checked_add(len).ok_or_else(overflow))?;
        let system_catalog = SystemCatalog::rtdb();
        let bytes = if let Some(spec) = system_catalog.lookup(table) {
            self.require_system_relation(spec.id)?;
            base.checked_add(spec.allocation_bound(database)?).ok_or_else(overflow)?
        } else {
            let declarations_only = self.declared_schema_only(snapshot, table);
            snapshot.snapshots().filter(|part| part.contains_table(table))
                .try_fold(base, |bytes, part| {
                    let schema = if declarations_only {
                        part.declared_table_schema_allocation_bound(database, table)?
                    } else {
                        part.table_schema_allocation_bound(database, table)?
                    };
                    bytes.checked_add(schema).ok_or_else(overflow)
                })?
        };
        let reservation = memory.reserve(bytes)?;
        Ok(self.binding(database, table)?.map(|binding| (binding, reservation)))
    }

    pub(crate) fn catalog_table_oid(&self, database: &str, table: &TableRef) -> Result<Option<i32>> {
        if SystemCatalog::rtdb().lookup(table).is_some() { return Ok(None); }
        self.database(database)?.table_oid(table)
    }

    /// Reserves schema enumeration and joins before creating the returned table bindings.
    /// Clones of the result share its retained allocation charge.
    pub fn tables_reserved(&self, database: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_observe::CatalogRows<TableBinding>> {
        let overflow = || invalid(crate::errors::CATALOG_SIZE, "Table metadata allocation exceeds addressable memory");
        let mut bytes = SystemCatalog::rtdb().allocation_bound(database)?;
        for partition in self.database(database)?.snapshots() { bytes = bytes.checked_add(partition.schema_allocation_bound(database)?).ok_or_else(overflow)?; }
        let reservation = memory.reserve(bytes)?;
        Ok(rtdb_observe::CatalogRows::new(self.tables(database)?, reservation))
    }
    pub fn database(&self, name: &str) -> Result<&DatabaseSnapshot> {
        self.databases.get(name).ok_or_else(|| Anomaly::from_code(rtdb_plan::errors::UNKNOWN_DB, format!("Unknown database: {name}")))
    }
    pub(crate) fn permits_table(&self, name: &QualifiedTable) -> bool {
        permits_stored_relation(&name.table)
    }

    fn declared_schema_only(&self, database: &DatabaseSnapshot, table: &TableRef) -> bool {
        self.restricts_schema && database.snapshots().any(|snapshot| snapshot.label_column(table).is_some())
    }

    fn permits_system_family(&self, family: SystemRelationFamily) -> bool {
        !self.restricts_schema || !matches!(family, SystemRelationFamily::Catalog | SystemRelationFamily::StorageInventory)
    }

    pub(crate) fn require_system_relation(&self, id: SystemRelationId) -> Result<()> {
        if !authorization_catalog_is_available(id) {
            return Err(authorization_catalog_unavailable());
        }
        if self.permits_system_family(id.family()) { return Ok(()); }
        Err(Anomaly::from_code(
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(),
            "Catalog and storage inventory system relations require unrestricted row visibility",
        ))
    }

    fn binding(&self, database: &str, table: &TableRef) -> Result<Option<TableBinding>> {
        let name = QualifiedTable { database: database.to_owned(), table: table.clone() };
        if !self.permits_table(&name) { return Ok(None); }
        let snapshots = self.database(database)?.snapshots();
        let mut binding = TableBinding::new(name, None, Default::default());
        if let Some(id) = binding.source().system_id() {
            self.require_system_relation(id)?;
            return Ok(Some(SystemCatalog::rtdb().binding(database, id)));
        }
        if !snapshots.clone().any(|snapshot| snapshot.contains_table(table)) { return Ok(None); }
        let mut columns: Option<StructFields<LogicalType>> = None;
        let oid = self.database(database)?.table_oid(table)?;
        let declarations_only = self.declared_schema_only(self.database(database)?, table);
        for snapshot in snapshots {
            if !snapshot.contains_table(table) { continue; }
            if declarations_only {
                rtdb_format::relation_types::add_declarations(columns.get_or_insert_with(StructFields::new), &snapshot.declared_columns(table));
                continue;
            }
            let next = snapshot.column_types(table);
            columns = Some(match columns { Some(previous) => rtdb_format::relation_types::merge_column_types(&previous, &next), None => next });
        }
        let columns = columns.unwrap_or_default();
        binding.oid = oid;
        binding.columns = columns;
        Ok(Some(binding))
    }
}

impl Catalog for CatalogSnapshot {
    fn default_database(&self) -> &str { &self.default_database }
    fn databases(&self) -> BTreeSet<String> { self.databases.keys().cloned().collect() }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> { self.binding(&name.database, &name.table) }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        let names = self.table_name_sources(database)?.collect::<BTreeSet<_>>();
        names.into_iter().map(|(schema, table)| {
            self.binding(database, &TableRef::new(schema, table))?.ok_or_else(|| invalid(crate::errors::MISSING_TABLE, "Enumerated table has no binding"))
        }).collect()
    }
    fn transaction_scoped(&self) -> bool { self.transaction_scoped }
}

fn permits_stored_relation(table: &TableRef) -> bool {
    !TableRef::retired_owned_schema(&table.schema) && !rtdb_index::generation::is_router_table(table)
        && !(table.schema == "xt" && table.table == "role_membership")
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
        let next = entry.oid as i32;
        if oid.is_some_and(|previous| previous != next) {
            return Err(Anomaly::from_code(crate::errors::PARTITION_TABLE_OID, "Partition catalogs disagree on table OID"));
        }
        *oid = Some(next);
    }
    Ok(())
}

impl CatalogSnapshot {
    /// Whether `database` lists `table` among the relations `table_name_sources` enumerates.
    fn lists_relation(&self, _database: &str, snapshot: &DatabaseSnapshot, table: &TableRef) -> bool {
        match SystemCatalog::rtdb().lookup(table) {
            Some(spec) => self.permits_system_family(spec.family),
            None => permits_stored_relation(table) && !self.declared_schema_only(snapshot, table)
                && snapshot.snapshots().any(|partition| partition.contains_table(table)),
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
            allocation.reserve(schema.len().saturating_add(table.len()).saturating_add(256))?;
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
}

#[derive(Clone, Debug)]
pub struct QueryOptions {
    pub batch_rows: usize,
    pub list_batch_rows: usize,
    /// Bytes a sort may hold, ordering scratch included, before it spills its block as a sorted run.
    pub sort_memory_bytes: usize,
    /// The largest limit a sort answers by keeping only its candidates; a larger one sorts blocks and spills them.
    pub top_k_rows: usize,
    /// Build-row threshold for join Bloom/IID filters; exceeding it disables the filters.
    pub join_build_rows: i64,
    /// Disk bytes one query's spill files may hold at once; zero refuses the first spilled byte.
    /// [`QueryOptions::UNLIMITED_SPILL`], the default, sets no limit, as XTDB sets none; a node may configure one.
    pub spill_limit_bytes: u64,
    pub materialized_spill_rows: usize,
    /// Bytes a materialized binding may buffer before it writes its pages to disk instead.
    pub materialized_memory_bytes: usize,
    pub bypass_temporal_pruning: bool,
    /// SQL GENERATE_SERIES excludes its endpoint when the process compatibility setting is enabled.
    pub generate_series_end_exclusive: bool,
}
impl QueryOptions {
    /// The spill limit that refuses no bytes: every node's default, embedded or server.
    pub const UNLIMITED_SPILL: u64 = u64::MAX;
}
impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            batch_rows: 1024, list_batch_rows: 1024, sort_memory_bytes: 64 << 20, top_k_rows: 12_800,
            join_build_rows: 100_000, spill_limit_bytes: Self::UNLIMITED_SPILL, materialized_spill_rows: 100_000,
            materialized_memory_bytes: 64 << 20, bypass_temporal_pruning: false, generate_series_end_exclusive: false,
        }
    }
}

/// How a statement is observed, stated when its context is built (Pass J §3.1 `Execution`; coordinator ruling
/// 2026-12-08): the execution observer its cursors record durations and errors to, the tracer and span parent its spans
/// open under, the application name those spans carry, and the CPU budget its pulls are measured against. Every
/// statement a host builds, wire reads included, carries the host's configured observation;
/// [`Observation::unobserved`] stands only where none is configured.
#[derive(Clone)]
pub struct Observation {
    pub observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub parent: Option<rtdb_observe::SpanContext>,
    pub application_name: Option<Arc<str>>,
    pub cpu: Option<Arc<crate::QueryCpu>>,
}

impl Observation {
    /// No observer, tracer, application name or CPU budget: a tool's or test's bare engine.
    pub fn unobserved() -> Self {
        Self { observer: None, tracer: None, parent: None, application_name: None, cpu: None }
    }
}

/// What a statement reads under, resolved by the session before its context is built (Pass J §3.1 `Execution`, §3.2;
/// coordinator ruling 2026-12-08): the statement clock and whether it was pinned, the session time zone, the system-time
/// cap every captured partition is lowered to, the redeemed snapshot token, the reader scope auth admission placed,
/// and the guard a delivery of its answer is checked against.
#[derive(Clone)]
pub struct ReadSettings<V = rtdb_value::labels::ReaderScope> {
    pub clock: rtdb_value::instant_text::Instant,
    pub pinned: bool,
    pub timezone: String,
    pub system_time_cap: Option<Timestamp>,
    pub snapshot_token: Option<Arc<str>>,
    pub reader_scope: V,
    pub delivery_guard: Option<Arc<dyn QueryDeliveryGuard>>,
}

impl<V> ReadSettings<V> {
    /// Reads at the observed instant under the caller's supplied scope, with no cap, token or delivery guard.
    pub fn at(clock: impl Into<rtdb_value::instant_text::Instant>, timezone: impl Into<String>, reader_scope: V) -> Self {
        Self {
            clock: clock.into(), pinned: false, timezone: timezone.into(), system_time_cap: None, snapshot_token: None,
            reader_scope, delivery_guard: None,
        }
    }
}

/// What a statement's own `SETTING` clause changes, resolved by the session once the statement is bound against its
/// context's catalog: a statement clock (pinned or observed), a lower system-time cap, and whether a redeemed snapshot
/// token is cleared.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementSettings {
    pub clock: Option<(rtdb_value::instant_text::Instant, bool)>,
    pub system_time_cap: Option<Timestamp>,
    pub clears_snapshot_token: bool,
}

/// Where a query's executions are observed and its spans are parented, and the application name the spans carry.
#[derive(Clone, Default)]
pub(crate) struct QueryTracing {
    pub observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub parent: Option<rtdb_observe::SpanContext>,
    pub application_name: Option<(Arc<str>, Arc<rtdb_budget::memory::MemoryReservation>)>,
}

impl QueryTracing {
    /// The tracer, if it records query spans.
    pub fn query_tracer(&self) -> Option<&Arc<dyn rtdb_observe::Tracer>> { self.tracer.as_ref().filter(|tracer| tracer.query_enabled()) }
}

/// Catalog and resources that SQL preparation can use without starting execution.
#[derive(Clone, Copy)]
pub struct QueryBinding<'a> {
    pub catalog: &'a CatalogSnapshot,
    pub memory: &'a Arc<MemoryBudget>,
    pub timezone: &'a str,
    pub generate_series_end_exclusive: bool,
    cancellation: &'a CancellationToken,
    owner_cancellation: &'a CancellationToken,
    tracer: Option<&'a Arc<dyn rtdb_observe::Tracer>>,
    parent: Option<rtdb_observe::SpanContext>,
}

impl QueryBinding<'_> {
    pub fn check_cancelled(self) -> Result<()> {
        check_cancellation(self.cancellation, self.owner_cancellation)
    }

    pub fn start_preparation_span(self, name: &'static str) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        self.tracer?.start(self.parent, name, &[])
    }
}

/// The ports a host's statements execute with, fixed when the host is assembled and stated when a context is built
/// (Pass J §3.1, I07-06): a context never gains or swaps one afterwards.
#[derive(Clone)]
pub struct QueryHost {
    pub entropy: Option<Arc<dyn rtdb_effects::Entropy>>,
    /// The clock deadlines and delivery are measured on; absent, the default database's buffer pool's.
    pub monotonic: Option<Arc<dyn rtdb_effects::Monotonic>>,
    pub wall: Option<Arc<dyn rtdb_effects::WallClock>>,
    /// The side-index plug-ins whose claims and read ports scans consult before opening (Pass K §2).
    pub side_indexes: Arc<crate::SideIndexes>,
}

impl QueryHost {
    /// A host with no effects, no wall clock and no derived index: the bare engine a tool or test runs.
    pub fn detached() -> Self {
        Self { entropy: None, monotonic: None, wall: None, side_indexes: Arc::new(crate::SideIndexes::empty()) }
    }

    /// A detached host drawing entropy and monotonic time from `effects`.
    pub fn of_effects(effects: &rtdb_effects::Effects) -> Self {
        Self { entropy: Some(Arc::clone(effects.entropy())), monotonic: Some(Arc::clone(effects.monotonic())), ..Self::detached() }
    }
}

/// An admitted catalog and the inputs for one execution.
/// Preparing a plan borrows the catalog while the admission still owns its capture pins.
#[derive(Clone)]
pub struct QueryAdmission {
    catalog: CatalogSnapshot,
    host: QueryHost,
    observation: Observation,
    settings: ReadSettings<rtdb_value::labels::ReadVisibility>,
    memory: Arc<MemoryBudget>,
    options: QueryOptions,
    cancellation: CancellationToken,
    owner_cancellation: CancellationToken,
}

impl QueryAdmission {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mut catalog: CatalogSnapshot, host: QueryHost, observation: Observation,
        settings: ReadSettings<impl Into<rtdb_value::labels::ReadVisibility>>,
        memory: Arc<MemoryBudget>, options: QueryOptions,
        cancellation: &CancellationToken, owner_cancellation: &CancellationToken,
    ) -> Result<Self> {
        if options.batch_rows == 0 || options.list_batch_rows == 0 || options.sort_memory_bytes == 0 {
            return Err(invalid(crate::errors::INVALID_OPTIONS, "Batch rows and sort bytes must be positive"));
        }
        let _ = catalog.database(&catalog.default_database)?;
        cap_system_time(&mut catalog, settings.system_time_cap)?;
        let ReadSettings { clock, pinned, timezone, system_time_cap, snapshot_token, reader_scope, delivery_guard } = settings;
        let settings = ReadSettings { clock, pinned, timezone, system_time_cap, snapshot_token, reader_scope: reader_scope.into(), delivery_guard };
        catalog.restricts_schema = settings.reader_scope.restricts_table(true);
        Ok(Self {
            catalog, host, observation, settings, memory, options,
            cancellation: cancellation.child_token(), owner_cancellation: owner_cancellation.child_token(),
        })
    }

    pub fn binding(&self) -> QueryBinding<'_> {
        QueryBinding {
            catalog: &self.catalog, memory: &self.memory, timezone: &self.settings.timezone,
            generate_series_end_exclusive: self.options.generate_series_end_exclusive,
            cancellation: &self.cancellation, owner_cancellation: &self.owner_cancellation,
            tracer: self.observation.tracer.as_ref().filter(|tracer| tracer.query_enabled()),
            parent: self.observation.parent,
        }
    }

    pub fn clock(&self) -> rtdb_value::instant_text::Instant { self.settings.clock }
    pub fn observes_execution(&self) -> bool { self.observation.observer.is_some() }
    pub fn snapshot_token(&self) -> Option<&str> { self.settings.snapshot_token.as_deref() }

    pub fn retention_deadline(&self) -> Option<rtdb_effects::Tick> {
        self.catalog.read_lease().and_then(|lease| lease.provider_cutoff())
    }

    pub fn under_trace_parent(mut self, parent: Option<rtdb_observe::SpanContext>) -> Self {
        if parent.is_some() { self.observation.parent = parent; }
        self
    }

    pub fn open(mut self, settings: StatementSettings) -> Result<Arc<QueryContext>> {
        let StatementSettings { clock, system_time_cap, clears_snapshot_token } = settings;
        cap_system_time(&mut self.catalog, system_time_cap)?;
        if let Some((clock, pinned)) = clock {
            self.settings.clock = clock;
            self.settings.pinned = pinned;
        }
        if clears_snapshot_token { self.settings.snapshot_token = None; }
        QueryContext::start(self)
    }
}

#[derive(Clone)]
pub struct QueryContext {
    pub catalog: CatalogSnapshot,
    pub memory: Arc<MemoryBudget>,
    pub current_time: rtdb_value::instant_text::Instant,
    pub timezone: String,
    pub session_env: Arc<rtdb_lang::SessionEnv>,
    pub statement_instant: rtdb_lang::StatementInstant,
    pub(crate) host: QueryHost,
    pub options: QueryOptions,
    pub cancellation: CancellationToken,
    pub(crate) owner_cancellation: CancellationToken,
    pub(crate) spill: Arc<SpillRegion>,
    pub(crate) tracing: QueryTracing,
    pub(crate) operator_root: Option<Arc<Self>>,
    pub(crate) text_bindings: Option<Arc<crate::text_scores::TextBindings>>,
    pub(crate) snapshot_token: Option<Arc<str>>,
    pub(crate) query_cpu: Option<Arc<crate::QueryCpu>>,
    delivery: QueryDelivery,
    visibility: rtdb_value::labels::ReadVisibility,
    read_ctx: rtdb_unit_store::ReadContextSlot,
}

fn default_session_env(timezone: &str, database: &str) -> Result<Arc<rtdb_lang::SessionEnv>> {
    let zone = rtdb_value::zone::ZoneId::parse(timezone)
        .unwrap_or_else(|_| rtdb_value::zone::ZoneId::utc());
    let session_memory = MemoryBudget::new(32 << 20);
    rtdb_lang::SessionEnv::new(
        zone,
        rtdb_lang::DeclaredLocale::root(),
        "xtdb",
        database,
        vec!["public".into()],
        rtdb_lang::ServerIdentity::current(),
        &session_memory,
    )
}

fn statement_instant(current_time: rtdb_value::instant_text::Instant, pinned: bool) -> rtdb_lang::StatementInstant {
    if pinned {
        rtdb_lang::StatementInstant::pinned(current_time)
    } else {
        rtdb_lang::StatementInstant::observed_instant(current_time, None)
    }
}

/// Lowers the system-time cap of every captured database partition to `cap`; refuses below the history floor.
fn cap_system_time(catalog: &mut CatalogSnapshot, cap: Option<Timestamp>) -> Result<()> {
    for (_, database) in catalog.database_snapshots_mut() {
        database.cap_partitions(cap)?;
    }
    Ok(())
}

#[async_trait::async_trait]
pub trait QueryDeliveryGuard: Send + Sync {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()>;
    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_delivery::delivery::ReleasePermit>> {
        self.check(cancellation).await?;
        Ok(None)
    }
}

#[derive(Clone)]
struct QueryDelivery {
    plaintext: Arc<PlaintextView>,
    guard: Option<Arc<dyn QueryDeliveryGuard>>,
}

impl QueryDelivery {
    async fn grant(
        &self, cancellation: &CancellationToken, owner: &CancellationToken,
        lease: Option<&rtdb_unit_store::ReadLease>,
    ) -> Result<PlaintextDelivery> {
        check_cancellation(cancellation, owner)?;
        let mut grant = owner.run_until_cancelled(cancellation.run_until_cancelled(self.plaintext.grant()))
            .await.flatten().ok_or_else(cancelled)??;
        if let Some(guard) = &self.guard
            && let Some(permit) = owner.run_until_cancelled(guard.release_permit(cancellation))
                .await.ok_or_else(cancelled)??
        {
            grant = grant.with_release_permit(permit);
        }
        if let Some(lease) = lease { lease.check()?; }
        check_cancellation(cancellation, owner)?;
        grant.check()?;
        Ok(grant)
    }
}

/// Delivery state for a result whose source work finished before publication.
pub struct MaterializedDelivery {
    delivery: QueryDelivery,
    cancellation: CancellationToken,
    owner_cancellation: CancellationToken,
    cutoff: Option<Arc<rtdb_unit_store::ReadLease>>,
}

impl MaterializedDelivery {
    pub async fn grant(&self) -> Result<PlaintextDelivery> {
        if let Some(cutoff) = &self.cutoff { cutoff.check()?; }
        let grant = self.delivery.grant(&self.cancellation, &self.owner_cancellation, self.cutoff.as_deref()).await?;
        let grant = match &self.cutoff {
            Some(cutoff) => grant.with_read_cutoff(Arc::clone(cutoff)),
            None => grant,
        };
        grant.check()?;
        Ok(grant)
    }
}

impl QueryContext {
    /// An unobserved statement on a [`QueryHost::detached`] host, cancelled by `parent_cancellation` alone.
    pub fn new(
        catalog: CatalogSnapshot, memory: Arc<MemoryBudget>, current_time: impl Into<rtdb_value::instant_text::Instant>,
        timezone: impl Into<String>, reader_scope: impl Into<rtdb_value::labels::ReadVisibility>, options: QueryOptions,
        parent_cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::observed(catalog, Observation::unobserved(), memory, current_time, timezone, reader_scope, options, parent_cancellation)
    }
    /// A statement on a [`QueryHost::detached`] host observed through `observation`, cancelled by `parent_cancellation`
    /// alone.
    #[allow(clippy::too_many_arguments)]
    pub fn observed(
        catalog: CatalogSnapshot, observation: Observation, memory: Arc<MemoryBudget>,
        current_time: impl Into<rtdb_value::instant_text::Instant>, timezone: impl Into<String>,
        reader_scope: impl Into<rtdb_value::labels::ReadVisibility>, options: QueryOptions, parent_cancellation: &CancellationToken,
    ) -> Result<Arc<Self>> {
        Self::hosted(catalog, QueryHost::detached(), observation, ReadSettings::at(current_time, timezone, reader_scope), memory, options, parent_cancellation, parent_cancellation)
    }
    /// A statement executing with `host`'s ports, observed through `observation`, reading under `settings`. Both
    /// cancellation sources end active pulls; cancelling a cursor leaves either parent unchanged. The query holds a child
    /// of each, so its per-row checks never contend on a token every query shares.
    #[allow(clippy::too_many_arguments)]
    pub fn hosted(catalog: CatalogSnapshot, host: QueryHost, observation: Observation, settings: ReadSettings<impl Into<rtdb_value::labels::ReadVisibility>>, memory: Arc<MemoryBudget>, options: QueryOptions, parent_cancellation: &CancellationToken, owner_cancellation: &CancellationToken) -> Result<Arc<Self>> {
        Self::start(QueryAdmission::new(catalog, host, observation, settings, memory, options, parent_cancellation, owner_cancellation)?)
    }

    fn start(admission: QueryAdmission) -> Result<Arc<Self>> {
        let QueryAdmission { mut catalog, host, observation, settings, memory, options, cancellation, owner_cancellation } = admission;
        let ReadSettings { clock: current_time, pinned, timezone, snapshot_token, reader_scope: visibility, delivery_guard, .. } = settings;
        let read_ctx = rtdb_unit_store::ReadContextSlot::new(
            rtdb_unit_store::ReadContext::foreground().with_lease(catalog.read_lease()),
        );
        catalog.bind_read_context(read_ctx.clone());
        let spill = Arc::new(SpillRegion::new(options.spill_limit_bytes)?);
        let session_env = default_session_env(&timezone, &catalog.default_database)?;
        let statement_instant = statement_instant(current_time, pinned);
        let monotonic = host.monotonic.clone().unwrap_or_else(|| Arc::clone(catalog.monotonic()));
        let plaintext = PlaintextView::new(Arc::clone(&memory), monotonic, host.wall.clone());
        let delivery = QueryDelivery { plaintext, guard: delivery_guard };
        let Observation { observer, tracer, parent, application_name, cpu } = observation;
        let mut tracing = QueryTracing { observer, tracer, parent, application_name: None };
        if tracing.query_tracer().is_some() {
            tracing.application_name = application_name.and_then(|name| {
                let reservation = memory.reserve(name.len().checked_add(64)?).ok()?;
                Some((name, reservation))
            });
        }
        Ok(Arc::new(Self { catalog, memory, current_time, timezone, session_env, statement_instant, host, options, cancellation, owner_cancellation, spill, tracing, operator_root: None, text_bindings: None, snapshot_token, query_cpu: cpu, delivery, visibility, read_ctx }))
    }

    /// This statement's context under the settings its own `SETTING` clause resolved to (Pass J §3.2): the clock it
    /// states, every captured partition lowered to its cap, and a cleared snapshot token.
    pub fn settled(mut self: Arc<Self>, settings: StatementSettings) -> Result<Arc<Self>> {
        if settings == StatementSettings::default() { return Ok(self); }
        let StatementSettings { clock, system_time_cap, clears_snapshot_token } = settings;
        let context = Arc::make_mut(&mut self);
        if clears_snapshot_token { context.snapshot_token = None; }
        if let Some((current_time, pinned)) = clock {
            context.current_time = current_time;
            context.statement_instant = statement_instant(current_time, pinned);
        }
        cap_system_time(&mut context.catalog, system_time_cap)?;
        Ok(self)
    }

    pub fn side_indexes(&self) -> &Arc<crate::SideIndexes> { &self.host.side_indexes }

    fn effective_monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> {
        self.host.monotonic.clone().unwrap_or_else(|| Arc::clone(self.catalog.monotonic()))
    }


    pub fn execution_observer(&self) -> Option<&Arc<dyn rtdb_observe::ExecutionObserver>> { self.tracing.observer.as_ref() }
    /// This context with its executions' spans opened under `parent`, keeping its tracer: a statement's own derivation
    /// as it opens its query span, without thread-local context.
    pub fn under_span(mut self: Arc<Self>, parent: Option<rtdb_observe::SpanContext>) -> Arc<Self> {
        Arc::make_mut(&mut self).tracing.parent = parent;
        self
    }
    /// This context traced by `tracer` under `parent`, for the crate's own tracing tests.
    #[cfg(test)]
    pub(crate) fn traced(mut self: Arc<Self>, tracer: Option<Arc<dyn rtdb_observe::Tracer>>, parent: Option<rtdb_observe::SpanContext>) -> Arc<Self> {
        let tracing = &mut Arc::make_mut(&mut self).tracing;
        tracing.tracer = tracer;
        tracing.parent = parent;
        self
    }

    pub fn binding(&self) -> QueryBinding<'_> {
        QueryBinding {
            catalog: &self.catalog, memory: &self.memory, timezone: &self.timezone,
            generate_series_end_exclusive: self.options.generate_series_end_exclusive,
            cancellation: &self.cancellation, owner_cancellation: &self.owner_cancellation,
            tracer: self.tracing.query_tracer(), parent: self.tracing.parent,
        }
    }


    pub fn visibility(&self) -> &rtdb_value::labels::ReadVisibility {
        &self.visibility
    }


    /// Holds the selected catalogs from before the first read through answer production.
    pub async fn reading<T>(self: &Arc<Self>, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        // Keep the work future pointer-sized across source admission and cancellation.
        let work = Box::pin(work);
        let _source = self.enter_reading().await?;
        let answer = self.read_before_cutoff(work).await?;
        self.grant_delivery().await?;
        Ok(answer)
    }

    /// Runs all source work and consumes this capture before returning its egress state.
    pub async fn materialize<T>(self: Arc<Self>, work: impl std::future::Future<Output = Result<T>>) -> Result<(T, MaterializedDelivery)> {
        let work = Box::pin(work);
        let answer = {
            let _source = self.enter_reading().await?;
            self.read_before_cutoff(work).await?
        };
        let delivery = MaterializedDelivery {
            delivery: self.delivery.clone(),
            cancellation: self.cancellation.clone(),
            owner_cancellation: self.owner_cancellation.clone(),
            cutoff: self.catalog.read_lease(),
        };
        drop(self);
        Ok((answer, delivery))
    }

    async fn enter_reading(self: &Arc<Self>) -> Result<rtdb_unit_store::ReadContextGuard<'_>> {
        self.check_cancelled()?;
        let view = self.owner_cancellation.run_until_cancelled(
            self.cancellation.run_until_cancelled(self.catalog.held_view()),
        ).await.flatten().ok_or_else(cancelled)??;
        let lease = self.catalog.read_lease();
        let active_ctx = rtdb_unit_store::ReadContext::foreground()
            .with_held_view(view)
            .with_lease(lease)
            .with_retained_owner(self.clone());
        let source = self.read_ctx.enter(active_ctx);
        for partition in self.catalog.database_snapshots().flat_map(|(_, database)| database.snapshots()) {
            if let Some(read) = partition.certified_read() {
                self.delivery.plaintext.track_certified_read(read)?;
            }
        }
        Ok(source)
    }

    async fn read_before_cutoff<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        let work = self.owner_cancellation.run_until_cancelled(self.cancellation.run_until_cancelled(work));
        if let Some(lease) = self.catalog.read_lease() {
            lease.run_before_cutoff(self.effective_monotonic().as_ref(), work).await?
        } else {
            work.await
        }.flatten().ok_or_else(cancelled)?
    }

    /// This context with each admitted database opened over exactly the stored tables in `scans` (Pass J §3.1: bind,
    /// then open the bound plan's footprint); a database opened before the context was built keeps its partitions.
    pub(crate) async fn open_statement(mut self: Arc<Self>, scans: &[&TableBinding]) -> Result<Arc<Self>> {
        if self.text_bindings.is_some() {
            Arc::make_mut(&mut self).text_bindings = None;
        }
        let mut tables: BTreeMap<&str, Vec<TableRef>> = BTreeMap::new();
        for scan in scans {
            let name = &scan.name;
            if !scan.source().is_stored()
                || self.catalog.databases.get(&name.database).is_none_or(|database| database.admitted.is_none()) {
                continue;
            }
            tables.entry(name.database.as_str()).or_default().push(name.table.clone());
        }
        if tables.is_empty() { return Ok(self); }
        let mut opened = Vec::with_capacity(tables.len());
        for (database, tables) in tables {
            self.check_cancelled()?;
            let Some(snapshot) = self.catalog.databases[database].opened(&tables).await? else { continue };
            opened.push((database.to_owned(), snapshot));
        }
        let catalog = &mut Arc::make_mut(&mut self).catalog;
        for (database, snapshot) in opened {
            if let Some(held) = catalog.database_mut(&database) { *held = snapshot; }
        }
        catalog.read_view = Arc::default();
        Ok(self)
    }

    /// Dynamic read-context source bound to this query's active [`Self::reading`] scope (Pass G §3.2).
    pub fn read_context_source(&self) -> rtdb_unit_store::ReadContextSource {
        rtdb_unit_store::ReadContextSource::dynamic(self.read_ctx.clone())
    }

    pub async fn delivery_grant(self: &Arc<Self>) -> Result<PlaintextDelivery> {
        let view = self.catalog.held_view().await?;
        let lease = self.catalog.read_lease();
        let active_ctx = rtdb_unit_store::ReadContext::foreground()
            .with_held_view(view.clone())
            .with_lease(lease.clone());
        let _read_guard = self.read_ctx.enter(active_ctx);
        let grant = self.grant_delivery().await?;
        Ok(grant.holding(view, lease))
    }

    async fn grant_delivery(&self) -> Result<PlaintextDelivery> {
        self.delivery.grant(&self.cancellation, &self.owner_cancellation, self.catalog.read_lease().as_deref()).await
    }

    /// An idle transport must release buffered results and their ordered catalog hold by this cutoff.
    pub fn retention_deadline(&self) -> Option<rtdb_effects::Tick> {
        self.catalog.read_lease().and_then(|lease| lease.provider_cutoff())
    }

    pub async fn retain_wire_scope(&self, until: rtdb_effects::Tick) -> Result<()> {
        if self.catalog.read_lease().is_some_and(|lease| {
            lease.local_cutoff(self.effective_monotonic().as_ref()).map_or(true, |cutoff| cutoff < until)
        }) {
            return Err(Anomaly::from_code(crate::errors::UNRETAINED, "The catalog lease cannot cover the exact read scope"));
        }
        self.catalog.held_view().await?;
        self.check_cancelled()
    }

    pub fn for_wire_scope_page(&self, cancellation: &CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            cancellation: cancellation.child_token(),
            owner_cancellation: self.cancellation.child_token(),
            ..self.clone()
        })
    }

    pub fn entropy(&self) -> Option<&dyn rtdb_effects::Entropy> { self.host.entropy.as_deref() }
    pub fn monotonic(&self) -> Option<&dyn rtdb_effects::Monotonic> { self.host.monotonic.as_deref() }

    pub fn check_cancelled(&self) -> Result<()> {
        check_cancellation(&self.cancellation, &self.owner_cancellation)
    }
    /// Checks for cancellation at the first of every 1024 indices: reading a token takes its lock, which per row adds up.
    pub fn check_cancelled_at(&self, index: usize) -> Result<()> {
        if index % 1024 == 0 { self.check_cancelled() } else { Ok(()) }
    }
    pub(crate) fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> {
        file.reader(Arc::clone(&self.memory), [self.cancellation.clone(), self.owner_cancellation.clone()])
    }

    pub fn spill_bytes(&self) -> u64 { self.spill.retained_bytes() }
    pub fn spill_peak_bytes(&self) -> u64 { self.spill.peak_bytes() }
    pub fn snapshot_token(&self) -> Option<&str> { self.snapshot_token.as_deref() }
    pub(crate) fn execution_child(&self) -> Arc<Self> {
        self.execution_child_with_memory(self.memory.scope())
    }
    pub(crate) fn execution_child_with_memory(&self, memory: Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(Self { memory, cancellation: self.cancellation.child_token(), ..self.clone() })
    }

    pub(crate) fn operator_scope(self: &Arc<Self>) -> Arc<Self> {
        debug_assert!(self.operator_root.is_none());
        Arc::new(Self { memory: self.memory.scope(), operator_root: Some(Arc::clone(self)), ..(**self).clone() })
    }
}

impl rtdb_columnar::BatchWork for QueryContext {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> { self.check_cancelled() }
}

impl rtdb_query_operators::keys::KeyWork for QueryContext {
    fn timezone(&self) -> &str { &self.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_lang::sql_eq_in_timezone(left, right, &self.timezone, scope)
    }
}

fn check_cancellation(cancellation: &CancellationToken, owner: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() || owner.is_cancelled() { return Err(cancelled()); }
    Ok(())
}

pub(crate) fn cancelled() -> Anomaly { Anomaly::from_code(rtdb_query_operators::errors::QUERY_CANCELLED, "Query execution was cancelled") }

#[derive(Clone)]
pub(crate) struct Execution {
    pub context: Arc<QueryContext>,
    pub parameters: Arc<rtdb_eval::parameters::BoundParameters>,
    pub outer: Arc<OuterRows>,
    pub bindings: Option<Arc<rtdb_query_operators::materialized::BindingScope>>,
    pub analysis: Option<Arc<crate::analysis::AnalysisNode>>,
}

impl Execution {
    pub(crate) fn scan_observation(&self) -> Arc<dyn rtdb_query_scan::ScanObservation> {
        match &self.analysis {
            Some(node) => Arc::clone(node) as Arc<dyn rtdb_query_scan::ScanObservation>,
            None => rtdb_query_scan::discarding_scan_observation(),
        }
    }

    pub(crate) fn operator_observation(&self) -> Arc<dyn rtdb_query_operators::trace::OperatorObservation> {
        match &self.analysis {
            Some(node) => Arc::clone(node) as Arc<dyn rtdb_query_operators::trace::OperatorObservation>,
            None => rtdb_query_operators::trace::discarding_operator_observation(),
        }
    }
}

pub(crate) struct ApplyArguments {
    schema: Arc<RuntimeSchema>,
    arguments: Vec<(usize, rtdb_plan::Expr)>,
    types: OnceLock<Arc<ParameterTypes>>,
}

impl ApplyArguments {
    pub(crate) fn new(schema: Arc<RuntimeSchema>, arguments: Vec<(usize, rtdb_plan::Expr)>) -> Self {
        Self { schema, arguments, types: OnceLock::new() }
    }

    pub(crate) async fn bind(&self, execution: &Execution, batch: Arc<rtdb_columnar::ColumnBatch>, row: usize) -> Result<Execution> {
        let outer_input = OuterInput { batch, row };
        let schema = self.schema.schema();
        let memory = &execution.context.memory;
        let scope = execution.scope()?;
        let size_error = || invalid(crate::errors::PARAMETER_COUNT, "Apply parameters exceed addressable memory");
        let parent_types = execution.parameters.types();
        let width = if self.types.get().is_none() {
            Some(self.arguments.iter().try_fold(parent_types.len(), |count, (index, _)| {
                index.checked_add(1).map(|next| count.max(next))
                    .ok_or_else(|| invalid(crate::errors::PARAMETER_COUNT, "Apply parameter index overflow"))
            })?)
        } else {
            None
        };
        let slots = self.arguments.len().checked_mul(std::mem::size_of::<(usize, OverlayValue)>()).ok_or_else(size_error)?;
        let draft = if let Some(width) = width {
            let inline = width.checked_mul(std::mem::size_of::<LogicalType>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let bound = parent_types.iter().try_fold(inline, |bytes, ty| {
                bytes.checked_add(ty.retained_bytes()?).ok_or_else(size_error)
            })?;
            let types_scope = scope.scratch();
            types_scope.reserve(bound)?;
            Some((width, types_scope))
        } else {
            None
        };
        scope.reserve(slots)?;
        let mut draft = draft.map(|(width, types_scope)| {
            let mut types = Vec::with_capacity(width);
            types.extend_from_slice(parent_types);
            types.resize(width, LogicalType::Null);
            (types, types_scope)
        });
        let mut parameters = Vec::with_capacity(self.arguments.len());
        for (index, expression) in &self.arguments {
            // A later type error must wait until the first reached row has evaluated its earlier arguments.
            if let Some((types, types_scope)) = &mut draft {
                let typed = execution.prepare_expression(expression, schema, types_scope)?;
                let result_type = typed.result_type();
                // The vector slots are already funded. Reserve the cloned type's owned layout before copying it.
                types_scope.reserve(result_type.retained_bytes()? - std::mem::size_of::<LogicalType>())?;
                types[*index] = result_type.clone();
            }
            if let rtdb_plan::Expr::Column { id, .. } = expression
                && let Some(position) = schema.position(*id)
                && let Some(binding) = ArrowBinding::new(Arc::clone(&outer_input.batch), position, row, Arc::clone(memory))
            {
                parameters.push((*index, OverlayValue::Arrow(binding)));
                continue;
            }
            let invocation = execution.prepare_expression(expression, schema, &scope)?;
            let value = execution.expressions().evaluate_apply_argument(&scope, &invocation, &outer_input).await?;
            parameters.push((*index, value));
        }
        let outer = execution.outer.prepend(&self.schema, outer_input, memory)?;
        let prepared = draft.map(|(types, scope)| ParameterTypes::from_scope(types, scope)).transpose()?;
        let types = self.types.get().or(prepared.as_ref()).expect("Apply parameter layout was prepared");
        let parameters = Arc::new(execution.parameters.overlay_sources(parameters, Arc::clone(types), memory)?);
        if let Some(types) = prepared {
            self.types.get_or_init(|| types);
        }
        Ok(Execution {
            context: Arc::clone(&execution.context),
            parameters,
            outer,
            bindings: execution.bindings.clone(),
            analysis: execution.analysis.clone(),
        })
    }
}

impl Execution {
    pub fn in_operator(mut self) -> Self {
        if self.context.operator_root.is_none() && (self.analysis.is_some() || self.context.tracing.parent.is_some()) {
            self.context = self.context.operator_scope();
        }
        self
    }

    pub fn child(&self, index: usize) -> Self {
        let mut execution = self.clone();
        if let Some(root) = &self.context.operator_root { execution.context = Arc::clone(root); }
        execution.analysis = self.analysis.as_ref().and_then(|node| node.child(index));
        execution
    }
    pub fn expressions(&self) -> ExpressionExecution {
        ExpressionExecution { context: self.context.clone(), parameters: Arc::clone(&self.parameters), outer: Arc::clone(&self.outer) }
    }
    pub fn scope(&self) -> Result<rtdb_budget::allocation::AllocationScope> { rtdb_budget::allocation::AllocationScope::new(&self.context.memory) }
    pub async fn evaluate(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema, row: &[Value]) -> Result<Value> {
        self.expressions().evaluate(scope, expression, schema, row).await
    }
    pub fn prepare_expression(&self, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema, scope: &rtdb_budget::allocation::AllocationScope) -> Result<rtdb_eval::Program> {
        self.expressions().prepare_expression(expression, schema, scope)
    }
    pub async fn evaluate_invocation(&self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_eval::Program, row: &[Value]) -> Result<Value> {
        self.expressions().evaluate_invocation(scope, invocation, row).await
    }
    pub async fn open_list(&self, expression: rtdb_plan::Expr, page_rows: Option<std::num::NonZeroUsize>) -> Result<rtdb_query_operators::list::ListCursor<QueryContext>> {
        let scope = self.scope()?;
        let schema = rtdb_plan::Schema::default();
        let page_rows = page_rows.map_or(self.context.options.list_batch_rows, std::num::NonZeroUsize::get);
        if let rtdb_plan::Expr::Call { dispatch, args, .. } = &expression
            && dispatch.scalar_id() == rtdb_plan::ScalarId::GenerateSeries
        {
            scope.reserve(rtdb_budget::allocation::checked_mul(args.len(), std::mem::size_of::<Value>())?)?;
            let mut values = Vec::with_capacity(args.len());
            for argument in args {
                values.push(self.evaluate(&scope, argument, &schema, &[]).await?);
            }
            let retained = scope.scratch();
            let series = rtdb_lang::series::prepare(&values, &retained)?;
            return Ok(rtdb_query_operators::list::ListCursor::from_series(
                series, retained.into_reservation()?, page_rows, Arc::clone(&self.context),
            ));
        }
        use rtdb_query_operators::list::ListCursor;
        if let rtdb_plan::Expr::List(cells) = expression {
            let execution = self.expressions();
            let memory = &self.context.memory;
            let initial = rtdb_budget::allocation::checked_mul(cells.len(), std::mem::size_of::<rtdb_eval::Program>())?;
            let bound = cells.iter().try_fold(initial, |bytes, cell| {
                rtdb_budget::allocation::checked_add(bytes, rtdb_plan::expression_allocation_bound(cell)?)
            })?;
            let mut reservation = memory.reserve(bound)?;
            let programs = cells.iter().map(|cell| execution.prepare_expression(cell, &schema, &scope))
                .collect::<Result<Vec<_>>>()?;
            let retained = programs.iter().try_fold(0, |bytes, program| {
                rtdb_budget::allocation::checked_add(bytes, program.retained_bytes()?)
            })?;
            let lease = Arc::get_mut(&mut reservation).expect("The list cursor owns its program reservation");
            if retained <= bound {
                lease.shrink_to(retained)?;
            } else {
                lease.grow_to(retained)?;
            }
            return Ok(ListCursor::from_expressions(programs, execution, Some(reservation), page_rows, Arc::clone(&self.context)));
        }
        use rtdb_value::logical::ListKind;
        let logical = expression.data_type();
        if logical != LogicalType::Nothing && logical.legs().into_iter().all(|leg| !matches!(leg.unencoded(),
            LogicalType::List { kind: ListKind::List | ListKind::Set | ListKind::FixedSizeList(_), .. }))
        {
            return Ok(ListCursor::from_values(Vec::new(), None, page_rows, Arc::clone(&self.context)));
        }
        let program = self.prepare_expression(&expression, &schema, &scope)?;
        use rtdb_eval::{ExpressionRow, parameters::OverlayValue};
        let values = match self.expressions().evaluate_list_capture(&scope, &program, ExpressionRow::Values(&[]))? {
            OverlayValue::Arrow(binding) => {
                if let Some((cell, backing)) = binding.list_cell()
                    && let Some((field, array, rows)) = cell.sequence_range()
                {
                    let metadata = field.size().checked_add(512).ok_or_else(rtdb_columnar::size_error)?;
                    let backing = self.context.memory.reserve_with_backing(metadata, [Arc::clone(backing)].into_iter())?;
                    return Ok(ListCursor::from_packed(array.slice(rows.start, rows.len()), Arc::new(field.clone()), backing, page_rows, Arc::clone(&self.context)));
                }
                Vec::new()
            }
            OverlayValue::Scalar(Value::List(items) | Value::FixedSizeList(items)) => {
                if let Some((field, array)) = items.packed_column() {
                    let backing = self.context.memory.reserve(items.retained_payload_bytes()?)?;
                    return Ok(ListCursor::from_packed(array, field, backing, page_rows, Arc::clone(&self.context)));
                }
                items.into_values()
            }
            OverlayValue::Scalar(Value::Set(items)) => items,
            OverlayValue::Scalar(_) => Vec::new(),
        };
        Ok(ListCursor::from_values(values, scope.into_reservation()?, page_rows, Arc::clone(&self.context)))
    }
}

#[cfg(test)]
mod apply_argument_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema};
    use rtdb_value::logical::ScalarType;

    #[test]
    fn a_detached_query_keeps_its_supplied_reader_scope() {
        use rtdb_value::labels::{ReadVisibility, ReaderScope};

        let database = DatabaseSnapshot::without_partitions(
            Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source,
        );
        let catalog = CatalogSnapshot::new("xtdb", [("xtdb".into(), database)].into()).unwrap();
        let context = QueryContext::new(catalog, MemoryBudget::new(1 << 24), Timestamp(0), "UTC",
            ReaderScope::PublicOnly, QueryOptions::default(), &CancellationToken::new()).unwrap();
        assert!(matches!(context.visibility(), ReadVisibility::Query(ReaderScope::PublicOnly)));
    }

    fn execution() -> Execution {
        let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(0), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new()).unwrap();
        let parameters = rtdb_eval::parameters::BoundParameters::infer(vec![Value::I64(7), Value::I64(8)], &memory).unwrap();
        Execution {
            context,
            parameters: Arc::new(parameters),
            outer: OuterRows::empty(&memory).unwrap(),
            bindings: None,
            analysis: None,
        }
    }

    fn input(id: u32, values: Vec<i64>, memory: &Arc<MemoryBudget>) -> (Arc<RuntimeSchema>, Arc<rtdb_columnar::ColumnBatch>) {
        let name = format!("c{id}");
        let field = Field {
            id: ColumnId(id), name: name.clone(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let schema = Schema::new(vec![field]).unwrap();
        let record = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(name, DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(values))],
        ).unwrap();
        let batch = rtdb_columnar::FundedBatch::admit_raw(record, memory).unwrap();
        (
            RuntimeSchema::fixed(&schema, memory).unwrap(),
            Arc::new(rtdb_columnar::ColumnBatch::from_funded(batch, memory).unwrap()),
        )
    }

    #[tokio::test]
    async fn apply_rows_share_types_across_pages_and_keep_sparse_overlays_lazy() {
        let execution = execution();
        let memory = &execution.context.memory;
        let baseline = memory.used_bytes();
        let (schema, first_page) = input(0, vec![11], memory);
        let (_, second_page) = input(0, vec![20, 22], memory);
        let first_page_owner = Arc::downgrade(&first_page);
        let column = schema.schema().fields()[0].expression();
        let i64_type = LogicalType::Scalar(ScalarType::I64);
        let arguments = ApplyArguments::new(schema, vec![
            (0, Expr::Literal(Value::I64(9))),
            (3, Expr::Literal(Value::Bool(false))),
            (3, column),
            (4, Expr::Parameter { index: 0, data_type: i64_type.clone() }),
        ]);

        let first = arguments.bind(&execution, first_page, 0).await.unwrap();
        let second = arguments.bind(&execution, second_page, 1).await.unwrap();
        assert!(std::ptr::eq(first.parameters.types(), second.parameters.types()));
        assert_eq!(second.parameters.types(), [i64_type.clone(), i64_type.clone(), LogicalType::Null, i64_type.clone(), i64_type]);
        assert_eq!(second.parameters.get(0).unwrap(), Some(&Value::I64(9)));
        assert_eq!(second.parameters.get(1).unwrap(), Some(&Value::I64(8)));
        assert_eq!(second.parameters.known_value(2), Some(&Value::Null));
        assert_eq!(second.parameters.get(4).unwrap(), Some(&Value::I64(7)));
        assert_eq!(second.parameters.get(5).unwrap(), None);
        assert_eq!(first.parameters.arrow_cell(3).unwrap().row, 0);
        assert_eq!(second.parameters.arrow_cell(3).unwrap().row, 1);
        assert!(first.parameters.known_value(3).is_none());
        assert!(second.parameters.known_value(3).is_none());
        assert_eq!(first.parameters.get(3).unwrap(), Some(&Value::I64(11)));
        drop(first);
        assert!(first_page_owner.upgrade().is_none());
        assert_eq!(second.parameters.get(3).unwrap(), Some(&Value::I64(22)));
        drop((arguments, second));
        assert_eq!(memory.used_bytes(), baseline);
    }

    #[tokio::test]
    async fn apply_reports_earlier_row_error_before_later_argument_type_error() {
        let execution = execution();
        let (schema, page) = input(0, vec![0, 2], &execution.context.memory);
        let column = schema.schema().fields()[0].expression();
        let missing = Expr::column(ColumnId(99), LogicalType::Scalar(ScalarType::I64));
        let divide = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(8)), column);
        let arguments = ApplyArguments::new(schema, vec![(0, divide), (1, missing)]);

        let error = arguments.bind(&execution, Arc::clone(&page), 0).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.lang/division-by-zero");
        assert!(arguments.types.get().is_none());
        let error = arguments.bind(&execution, page, 1).await.err().unwrap();
        assert_eq!(error.code.name, "rtdb.eval/missing-column");
        assert!(arguments.types.get().is_none());
    }

    #[tokio::test]
    async fn nested_apply_retains_outer_schema_and_source_in_depth_order() {
        let execution = execution();
        let memory = &execution.context.memory;
        let (parent_schema, parent_page) = input(10, vec![1, 2], memory);
        let (child_schema, child_page) = input(20, vec![3], memory);
        let parent_page_owner = Arc::downgrade(&parent_page);
        let parent_schema_owner = Arc::downgrade(&parent_schema);
        let parent_arguments = ApplyArguments::new(parent_schema, vec![]);
        let child_arguments = ApplyArguments::new(child_schema, vec![]);
        let parent = parent_arguments.bind(&execution, parent_page, 1).await.unwrap();
        let child = child_arguments.bind(&parent, child_page, 0).await.unwrap();

        drop((parent_arguments, parent));
        let schema = parent_schema_owner.upgrade().unwrap();
        assert!(std::ptr::eq(child.outer.schemas().nth(1).unwrap(), schema.schema()));
        assert_eq!(child.outer.schemas().next().unwrap().fields()[0].id, ColumnId(20));
        assert!(parent_page_owner.upgrade().is_some());
        use rtdb_eval::ParameterValues as _;
        let inputs = ExpressionInputs { parameters: &child.parameters, outer: &child.outer };
        assert_eq!(inputs.correlated_value(0, ColumnId(20)).unwrap(), Some(Value::I64(3)));
        assert_eq!(inputs.correlated_value(1, ColumnId(10)).unwrap(), Some(Value::I64(2)));
        assert_eq!(inputs.correlated_value(2, ColumnId(10)).unwrap(), None);
        drop((child, schema));
        assert!(parent_page_owner.upgrade().is_none());
        assert!(parent_schema_owner.upgrade().is_none());
    }
}




#[test]
fn outer_bindings_past_addressable_memory_are_a_program_limit() {
    let error = outer_bindings_size();
    assert_eq!(error.code.name, "rtdb.query/expression-size");
    assert!(error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::Program))));
}

#[cfg(test)]
#[tokio::test]
async fn held_view_retains_catalog_permit_and_certified_read_after_snapshot_release() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_catalog::TrieCatalog;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_catalog::TableCatalog;
    use rtdb_value::{time::Interval, ordered::StructFields, position::{TransactionKey, TxId}, value::Value};

    let memory = MemoryBudget::new(4 << 20);
    let base = Snapshot::new(
        Arc::new(TrieCatalog::default()),
        Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, Default::default())), rtdb_keys::memory::lineage_keys(),
    );
    let mut buffer = TransactionBuffer::new(
        base,
        TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) },
        Arc::clone(&memory),
    )?;
    buffer.put(
        TableRef::new("public", "items"),
        StructFields::from([("_id".into(), Value::I64(1)), ("label".into(), Value::Utf8("held".into()))]),
        Interval::ALL,
    )?;
    let live = Arc::new(LiveIndex::new(None, Default::default()).apply(&buffer.stage()?)?);
    let catalog_permit = Arc::new(());
    let certified = Arc::new(rtdb_observe::CertifiedRead {
        invocation: [1; 16], stream: "catalog".into(), epoch: 2, ensemble: [3; 32],
        through: 4, decision: [5; 32],
    });
    let time = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let lease = Arc::new(rtdb_unit_store::ReadLease::new(10, {
        let time = Arc::clone(&time);
        Arc::new(move || time.load(std::sync::atomic::Ordering::Relaxed))
    }));
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), live, rtdb_keys::memory::lineage_keys())
        .with_catalog_read(Arc::clone(&catalog_permit) as Arc<dyn std::any::Any + Send + Sync>)
        .with_certified_read(Arc::clone(&certified));
    assert!(memory.used_bytes() > 0);

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let mut catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        Arc::clone(&storage),
        crate::open_source,
    ))]))?;
    catalog.read_lease = Some(Arc::clone(&lease));
    assert!(Arc::ptr_eq(&lease, &catalog.read_lease().unwrap()));

    let held = catalog.held_view().await?;
    time.store(10, std::sync::atomic::Ordering::Relaxed);
    assert!(catalog.check_view_lease().is_err());
    drop(catalog);

    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(Arc::strong_count(&catalog_permit), 2);
    assert_eq!(Arc::strong_count(&certified), 2);
    assert_eq!(Arc::strong_count(&storage), 2);

    drop(held);
    assert_eq!(Arc::strong_count(&catalog_permit), 1);
    assert_eq!(Arc::strong_count(&certified), 1);
    assert_eq!(Arc::strong_count(&storage), 1);
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn materialized_grants_keep_the_cutoff_while_lazy_grants_keep_the_catalog() -> Result<()> {
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_catalog::{TableCatalog, TrieCatalog};
    use rtdb_fold_persisted::live::LiveIndex;

    let permit = Arc::new(());
    let source = Arc::downgrade(&permit);
    let snapshot = Snapshot::new(
        Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, Default::default())), rtdb_keys::memory::lineage_keys(),
    ).with_catalog_read(permit);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let mut catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot), storage, crate::open_source,
    ))]))?;
    let time = Arc::new(AtomicI64::new(0));
    let clock = Arc::clone(&time);
    let cutoff = 10_000_000;
    catalog.read_lease = Some(Arc::new(rtdb_unit_store::ReadLease::new(cutoff, Arc::new(move || clock.load(Ordering::Relaxed)))));
    let context = QueryContext::new(catalog, MemoryBudget::new(4 << 20), Timestamp(1), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new())?;

    let lazy = context.delivery_grant().await?;
    let (_, delivery) = context.materialize(async { Ok(()) }).await?;
    assert!(source.upgrade().is_some());
    drop(lazy);
    assert!(source.upgrade().is_none());

    let materialized = delivery.grant().await?;
    assert!(materialized.is_bounded());
    time.store(cutoff, Ordering::Relaxed);
    assert!(materialized.check().is_err());
    assert!(delivery.grant().await.is_err());
    Ok(())
}

#[cfg(test)]
mod accelerator_tests {
    use rtdb_format::table_keys::TrieKey;
    use rtdb_catalog::{CatalogTrie, TrieCatalog};
    use rtdb_fold_persisted::PartitionState;
    use rtdb_value::coord::Version;

    use super::*;

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    fn view(capped: &[bool]) -> Arc<TrieCatalog> {
        let tries = capped.iter().zip(1..).map(|(capped, through)| {
            CatalogTrie::notification(TrieKey::l0(Version(through)).unwrap(), 0, None).unwrap().with_fork_cap(capped.then_some(rtdb_catalog::ForkCap { at: through, position: 1, system_time: Timestamp(5) }))
        });
        Arc::new(TrieCatalog::default().with_live_tries(docs(), tries, Timestamp(10)).unwrap())
    }

    /// Home's state read as two shares beside shard 1's (SHARD-v1 §4): a listing reads each shard's state once.
    #[test]
    fn a_read_across_shards_lists_each_shard_s_state_once_and_one_shard_lists_every_partition() {
        let empty = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap().value().snapshot();
        let (home, shard) = (empty.clone().with_trie_catalog(view(&[false])), empty.with_trie_catalog(view(&[false, false])));
        let read = |snapshot: &Snapshot| rtdb_fold_persisted::read::over_bare_snapshot(snapshot.clone());
        use rtdb_fold_persisted::read::{DatabaseCapture, NonEmpty, Partition};
        use rtdb_value::id::Iid;
        let share = |placed: bool, home: bool| PartitionShare::Shard { placed: placed.then(|| (Iid([0; 16]), Iid([0xff; 16]))), home };
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let home_read = read(&home);
        let capture = DatabaseCapture::new(
            home_read.cut(),
            temporal_basis_for_read(&home_read).unwrap(),
            None,
            NonEmpty::new(
                Partition::new(home_read.clone(), share(true, false)),
                vec![
                    Partition::new(home_read, share(false, true)),
                    Partition::new(read(&shard), share(true, false)),
                ],
            ),
            Arc::clone(&storage),
        );
        let sharded = DatabaseSnapshot::from_capture(capture, crate::open_source);
        assert_eq!(sharded.partitions().len(), 3);
        assert_eq!(sharded.partitions()[0].read().cut(), read(&home).cut());
        assert_eq!(sharded.partitions()[0].share(), &share(true, false));
        assert_eq!(sharded.partitions()[1].share(), &share(false, true));
        let narrowed = sharded.narrowed_to(&sharded.partitions()[1]).unwrap();
        assert_eq!(narrowed.partitions()[0].read().cut(), sharded.partitions()[1].read().cut());
        assert_eq!(narrowed.partitions()[0].share(), &share(false, true));
        let placed = sharded.narrowed_to(&sharded.partitions()[0]).unwrap();
        assert_eq!(placed.partitions()[0].share(), &share(true, false));
        assert!(sharded.narrowed_to(&narrowed.partitions()[0]).is_none());
        let listed = sharded.listed_partitions();
        assert_eq!(listed.len(), 2, "home's two shares are one state");
        assert!(Arc::ptr_eq(listed[0].trie_catalog_ref(), home.trie_catalog_ref()));
        assert!(Arc::ptr_eq(listed[1].trie_catalog_ref(), shard.trie_catalog_ref()));
        let whole = DatabaseSnapshot::new(vec![read(&home), read(&home)], storage, crate::open_source);
        assert_eq!(whole.listed_partitions().len(), 2, "a database of one shard lists every partition, as before");
    }
}

#[cfg(test)]
#[test]
fn spill_replay_honours_execution_and_owner_cancellation_and_releases_its_quota() -> Result<()> {
    use rtdb_unit_store::cache::BufferPool;
    use std::collections::BTreeMap;

    assert_eq!(crate::QueryOptions::default().spill_limit_bytes, crate::QueryOptions::UNLIMITED_SPILL);
    for cancel_owner in [false, true] {
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source))]))?;
        let parent = CancellationToken::new();
        let owner = CancellationToken::new();
        let memory = MemoryBudget::new(1 << 20);
        let context = QueryContext::hosted(catalog, QueryHost::detached(), crate::Observation::unobserved(), crate::ReadSettings::at(rtdb_value::timestamp::Timestamp(0), "UTC", rtdb_value::labels::ReaderScope::Unrestricted), Arc::clone(&memory), QueryOptions::default(), &parent, &owner)?;
        let execution = context.execution_child();
        let mut writer = context.spill.create(&context.memory)?;
        writer.write_frame(b"first")?;
        writer.write_frame(&[0])?;
        let file = writer.finish()?;
        let stored_bytes = context.spill_bytes();
        assert!(stored_bytes > 22);
        let mut reader = execution.spill_reader(&file)?;
        let manifest_bytes = memory.used_bytes();
        let (bytes, charge) = reader.read_frame(1)?.unwrap();
        assert_eq!(bytes.as_slice(), b"first");

        if cancel_owner { owner.cancel(); } else { execution.cancellation.cancel(); }
        assert!(!context.cancellation.is_cancelled());
        assert_eq!(reader.read_frame(1).err().unwrap(), cancelled());
        assert_eq!(reader.read_columns(0).err().unwrap(), cancelled());
        assert!(manifest_bytes > 0);
        assert_eq!(memory.used_bytes(), manifest_bytes + charge.bytes());
        assert_eq!(context.spill_bytes(), stored_bytes);

        drop((reader, file));
        assert_eq!(context.spill_bytes(), 0);
        drop((bytes, charge));
        assert_eq!(memory.used_bytes(), 0);
    }
    Ok(())
}

impl ExpressionContext for QueryContext {
    fn functions(&self) -> &rtdb_lang::FunctionCatalog { self.side_indexes().functions() }
    fn text_scores(&self) -> Option<&dyn rtdb_lang::context::TextScores> {
        self.text_bindings.as_deref().map(|bindings| bindings as &dyn rtdb_lang::context::TextScores)
    }
    fn session_env(&self) -> &rtdb_lang::SessionEnv { &self.session_env }
    fn statement_instant(&self) -> rtdb_lang::StatementInstant { self.statement_instant }
    fn current_time(&self) -> rtdb_value::instant_text::Instant { self.current_time }
    fn timezone(&self) -> &str { &self.timezone }
    fn entropy(&self) -> Option<&dyn rtdb_effects::Entropy> { self.host.entropy.as_deref() }
    fn monotonic(&self) -> Option<&dyn rtdb_effects::Monotonic> { self.host.monotonic.as_deref() }
    fn catalog(&self) -> Option<&dyn rtdb_lang::PgCatalogLookup> { Some(&self.catalog) }
    fn snapshot_token(&self) -> Option<&str> { self.snapshot_token() }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn owner_cancellation(&self) -> &CancellationToken { &self.owner_cancellation }
    fn observes_operators(&self) -> bool { crate::trace::operator_evidence_enabled(self) }
}

impl rtdb_columnar::BatchWork for Execution {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.context.check_cancelled() }
}

impl rtdb_query_operators::batch_join::JoinWork for QueryContext {
    fn join_build_rows(&self) -> i64 { self.options.join_build_rows }
    fn create_spill(&self) -> Result<rtdb_query_operators::spill::SpillWriter> { self.spill.create(&self.memory) }
    fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> { self.spill_reader(file) }
}

impl rtdb_query_operators::materialized::MaterializedWork for QueryContext {
    fn materialized_spill_rows(&self) -> usize { self.options.materialized_spill_rows }
    fn materialized_memory_bytes(&self) -> usize { self.options.materialized_memory_bytes }
    fn create_spill(&self) -> Result<rtdb_query_operators::spill::SpillWriter> { self.spill.create(&self.memory) }
    fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> { self.spill_reader(file) }
}

/// An in-memory database of committed writes with no persistent store behind it.
pub struct MemoryDatabase(rtdb_fold_persisted::PartitionState);

impl Default for MemoryDatabase {
    fn default() -> Self {
        Self(rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap())
    }
}

impl MemoryDatabase {
    /// Commits a put of `document` into `table` over `valid`, as the transaction `key`.
    pub fn put(
        &self,
        key: rtdb_value::position::TransactionKey,
        table: TableRef,
        document: rtdb_value::ordered::StructFields<rtdb_value::value::Value>,
        valid: rtdb_value::time::Interval,
        memory: &Arc<MemoryBudget>,
    ) {
        let mut buffer = rtdb_fold_persisted::live::TransactionBuffer::new(
            self.0.value().snapshot(),
            key,
            Arc::clone(memory),
        ).unwrap();
        buffer.put(table, document, valid).unwrap();
        self.0.apply(&buffer.stage().unwrap()).unwrap();
    }

    /// The engine's database over the committed writes so far, over a fresh in-memory buffer pool.
    pub fn snapshot(&self, monotonic: Arc<dyn rtdb_effects::Monotonic>) -> DatabaseSnapshot {
        DatabaseSnapshot::new(
            vec![rtdb_fold_persisted::read::over_bare_snapshot(self.0.value().snapshot())],
            Arc::new(BufferPool::in_memory(1 << 20, monotonic)),
            crate::open_source,
        )
    }
}
