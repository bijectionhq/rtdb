use rtdb_query_operators::expression_execution::{ExpressionContext, ExpressionExecution, ExpressionInputs, OuterInput, OuterRows, outer_bindings_size};
use rtdb_query_operators::spill::{SpillFile, SpillReader, SpillRegion};
use rtdb_store::ObjectStore as _;
use rtdb_query_functions::parameters::{ArrowBinding, OverlayValue, ParameterTypes};
use rtdb_value::ordered::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use rtdb_fold_persisted::read::partition_share::PartitionShare;
use rtdb_query_scan::CandidateIids;
use rtdb_query_operators::RuntimeSchema;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::read::Read;
use rtdb_fold_core::erase_mask::{EraseMark, LineageErasures};
use rtdb_plan::{Catalog, CatalogRuntime, QualifiedTable, TableBinding};
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::sealing::{PlaintextDelivery, PlaintextView};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{Iid, TableRef}, logical::LogicalType, timestamp::Timestamp, value::Value};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    invalid,
    read_capture::{AdmittedDatabase, DatabaseCapture, ReadAdmission},
};

/// One database as a query reads it.
/// Each partition comes from a [`Read`], and serves the rows its [`PartitionShare`] names: every row, except in a read
/// across shards (SHARD-v1 §4), where each partition serves the rows one shard owns.
#[derive(Clone)]
pub struct DatabaseSnapshot {
    partitions: Vec<Snapshot>,
    /// Parallel to `partitions`.
    shares: Vec<PartitionShare>,
    pub storage: Arc<BufferPool>,
    scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    scan_source: Arc<dyn rtdb_query_scan::ScanSource>,
}

impl DatabaseSnapshot {
    pub fn new(
        reads: Vec<Read>, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let scan_source = scan_factory(&storage);
        let partitions: Vec<Snapshot> = reads.into_iter().map(Read::into_snapshot).collect();
        let shares = vec![PartitionShare::Whole; partitions.len()];
        Self { partitions, shares, storage, scan_factory, scan_source }
    }

    /// A database read across shards at one version (SHARD-v1 §4): each read with the rows it serves.
    pub fn sharded(
        parts: Vec<(Read, PartitionShare)>, storage: Arc<BufferPool>,
        scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let scan_source = scan_factory(&storage);
        let (partitions, shares): (Vec<Snapshot>, Vec<PartitionShare>) =
            parts.into_iter().map(|(read, share)| (read.into_snapshot(), share)).unzip();
        Self { partitions, shares, storage, scan_factory, scan_source }
    }

    /// [`Self::sharded`] of each shard's read at one version, every read serving the rows its shard owns by `placement`:
    /// one partition per share ([`PartitionShare::shares_of`]), so no row is read twice where a split left one file in
    /// two catalogs.
    pub fn across_shards(
        placement: &rtdb_fold_persisted::meta::ShardPlacement, reads: Vec<(rtdb_format::log_record::shard::ShardId, Read)>,
        storage: Arc<BufferPool>, scan_factory: fn(&Arc<BufferPool>) -> Arc<dyn rtdb_query_scan::ScanSource>,
    ) -> Self {
        let parts = reads.into_iter().flat_map(|(shard, read)| {
            PartitionShare::shares_of(shard, placement).into_iter().map(move |share| (read.clone(), share))
        }).collect();
        Self::sharded(parts, storage, scan_factory)
    }

    /// Whether this is one read a transaction resolves against: its one partition, or a read across shards at one
    /// version (SHARD-v1 §4), each partition serving its shard's share of the rows.
    fn resolves_one_read(&self) -> bool {
        match self.partitions.len() {
            0 => false,
            1 => true,
            _ => self.shares.iter().all(|share| matches!(share, PartitionShare::Shard { .. })),
        }
    }

    /// The rows the partition at `index` serves.
    pub fn share(&self, index: usize) -> &PartitionShare { self.shares.get(index).unwrap_or(&PartitionShare::Whole) }

    /// Whether some partition serves less than every row: a read across shards, whose scans keep to each share and
    /// take neither an index's narrowing nor a split into fragments.
    pub fn is_shared(&self) -> bool { self.shares.iter().any(|share| *share != PartitionShare::Whole) }

    /// The partitions a listing of the database's tables reads: every partition, except across shards (SHARD-v1 §4),
    /// where one shard's state is several partitions, one per share, and is listed once.
    pub fn listed_partitions(&self) -> Vec<&Snapshot> {
        if !self.is_shared() {
            return self.partitions.iter().collect();
        }
        let mut listed: Vec<&Snapshot> = Vec::with_capacity(self.partitions.len());
        for partition in &self.partitions {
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
        for snapshot in &self.partitions {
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

    /// This database narrowed to `partition`, one of its own snapshots, so still under the reads that built it;
    /// `None` where `partition` is not one of them.
    pub fn narrowed_to(&self, partition: &Snapshot) -> Option<Self> {
        let index = self.partitions.iter().position(|held| std::ptr::eq(held, partition))?;
        Some(Self { partitions: vec![self.partitions[index].clone()], shares: vec![self.share(index).clone()],
            storage: Arc::clone(&self.storage), scan_factory: self.scan_factory, scan_source: Arc::clone(&self.scan_source) })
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

    /// The filtered snapshot of each read.
    pub fn partitions(&self) -> &[Snapshot] { &self.partitions }

    /// The same database read through `reads`.
    /// Each partition keeps its share where `reads` replaces the partitions one for one.
    pub(crate) fn set_reads(&mut self, reads: Vec<Read>) {
        self.partitions = reads.into_iter().map(Read::into_snapshot).collect();
        if self.shares.len() != self.partitions.len() {
            self.shares = vec![PartitionShare::Whole; self.partitions.len()];
        }
    }

    /// The same database read through `parts`, each serving the rows its share names.
    pub(crate) fn set_shared_reads(&mut self, parts: Vec<(Read, PartitionShare)>) {
        (self.partitions, self.shares) = parts.into_iter().map(|(read, share)| (read.into_snapshot(), share)).unzip();
    }

    pub(crate) fn set_partition_cap(&mut self, index: usize, cap: Option<Timestamp>) -> Result<()> {
        let partition = &mut self.partitions[index];
        *partition = partition.clone().with_system_time_cap(cap)?;
        Ok(())
    }

    /// Omitted token times read through the captured head, even if an earlier setting capped the partition.
    pub(crate) fn at_token_times(&self, times: Option<&[Option<rtdb_value::instant_text::Instant>]>) -> Result<Self> {
        let partitions = self.partitions.iter().enumerate().map(|(index, snapshot)| {
            if snapshot.has_overlays() {
                return Err(Anomaly::new(AnomalyCategory::Unsupported, "rtdb/snapshot-token-overlay", "A SQL snapshot token cannot name a read with world overlays"));
            }
            let Some(time) = times.and_then(|times| times.get(index)).copied().flatten() else {
                return snapshot.clone().with_system_time_cap(snapshot.tx_basis().map(|head| head.system_time));
            };
            if snapshot.tx_basis().is_none_or(|head| rtdb_value::instant_text::Instant::from(head.system_time) < time) {
                return Err(crate::unindexed_tx(time, snapshot.tx_basis()));
            }
            snapshot.clone().with_system_time_cap(Some(time.as_micros()?))
        }).collect::<Result<_>>()?;
        Ok(Self { partitions, shares: self.shares.clone(), storage: Arc::clone(&self.storage), scan_factory: self.scan_factory,
            scan_source: Arc::clone(&self.scan_source) })
    }

    /// The same database with each of `erasures` masking its iid through its mark in every partition.
    pub(crate) fn mask(&mut self, erasures: &[(TableRef, Iid, EraseMark)]) {
        if erasures.is_empty() { return; }
        for partition in &mut self.partitions {
            let mut masks = LineageErasures::clone(partition.lineage_erasures());
            for (table, iid, mark) in erasures { masks.erase_through(table, *iid, *mark); }
            *partition = partition.clone().with_lineage_erasures(Arc::new(masks));
        }
    }

    /// The iids of `table` in this database, which every partition derives under the same lineage key.
    pub fn iids(&self, table: &TableRef) -> Result<rtdb_keys::lineage::TableIids> {
        self.partitions.first()
            .ok_or_else(|| Anomaly::fault("rtdb.query/no-partition", "A database snapshot has no partition to derive iids under"))?
            .id_iids(table)
    }

    /// How `table`'s rows are found from the `_id` and locality value a read binds (SHARD-v1 §7), which every partition
    /// derives under the same lineage key and placement class.
    pub fn row_iids(&self, table: &TableRef) -> Result<rtdb_keys::lineage::RowIids> {
        self.partitions.first()
            .ok_or_else(|| Anomaly::fault("rtdb.query/no-partition", "A database snapshot has no partition to derive iids under"))?
            .row_iids(table)
    }

    /// The seeds this database's meta-file blooms are hashed under, which every partition shares with its lineage.
    pub fn stats_seed(&self) -> Result<rtdb_value::id::StatsSeed> {
        self.partitions.first().map(Snapshot::stats_seed)
            .ok_or_else(|| Anomaly::fault("rtdb.query/no-partition", "A database snapshot has no partition to seed its statistics"))
    }
}

/// The resolved partitions a statement opens under its captured cut.
#[derive(Debug)]
pub struct StatementPartitions(Vec<Read>);

impl From<Vec<Read>> for StatementPartitions {
    fn from(reads: Vec<Read>) -> Self {
        Self(reads)
    }
}

impl StatementPartitions {
    pub fn into_reads(self) -> Vec<Read> {
        self.0
    }


    pub fn from_read(read: Read) -> Self {
        Self(vec![read])
    }
}

/// Makes the tables one statement scans resident just before it executes, for a capture that holds its cut rather than a
/// snapshot with every table already resident.
#[async_trait::async_trait]
pub trait StatementResidency: Send + Sync {
    /// `database`'s partitions at the capture's cut, with `tables` resident; `None` keeps the partitions the context
    /// captured.
    async fn resident(&self, database: &str, tables: &[TableRef]) -> Result<Option<StatementPartitions>>;
}

#[derive(Clone, Debug)]
pub struct OrderedIndexStorage {
    pub table: TableRef,
    pub name: String,
    pub version: i64,
    pub through_block: i64,
    pub bytes: i64,
}

#[async_trait::async_trait]
pub trait OrderedIndexInventory: Send + Sync {
    /// Resolve the published index files for the database in this query's captured catalog.
    async fn sample(&self, database: &str, context: &QueryContext) -> Result<rtdb_observe::CatalogRows<OrderedIndexStorage>>;
}

#[derive(Clone)]
pub struct CatalogSnapshot {
    pub(crate) default_database: String,
    databases: Arc<BTreeMap<String, DatabaseCapture>>,
    transaction_scoped: bool,
    archive_history: bool,
    restricted_table: Option<(QualifiedTable, Option<CandidateIids>)>,
    pub(crate) runtime: Option<Arc<dyn CatalogRuntime>>,
    pub(crate) ordered_indexes: Option<Arc<dyn OrderedIndexInventory>>,
    pub(crate) fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>,
    pub(crate) fragment_origin: Option<rtdb_query_scan::FragmentOrigin>,
    read_lease: Option<Arc<rtdb_unit_store::ReadLease>>,
    read_view: Arc<async_lock::OnceCell<Arc<rtdb_unit_store::HeldView>>>,
    delivery_owner: Option<(Arc<dyn Send + Sync>, Instant)>,
    statement_residency: Option<Arc<dyn StatementResidency>>,
}



impl CatalogSnapshot {
    pub fn new(default_database: impl Into<String>, databases: BTreeMap<String, DatabaseSnapshot>, transaction_scoped: bool) -> Result<Self> {
        let databases = databases.into_iter().map(|(name, snapshot)| (name, DatabaseCapture::Legacy(snapshot))).collect();
        Self::from_captures(default_database.into(), databases, transaction_scoped)
    }

    pub fn new_admitted(default_database: impl Into<String>, databases: BTreeMap<String, AdmittedDatabase>) -> Result<Self> {
        let databases = databases.into_iter().map(|(name, database)| (name, DatabaseCapture::Admitted(database))).collect();
        Self::from_captures(default_database.into(), databases, false)
    }

    fn from_captures(default_database: String, databases: BTreeMap<String, DatabaseCapture>, transaction_scoped: bool) -> Result<Self> {
        if !databases.contains_key(&default_database) { return Err(invalid("missing-default-database", "Default database has no pinned snapshot")); }
        if transaction_scoped && databases.len() != 1 { return Err(invalid("transaction-catalog-scope", "An index-time query must contain exactly its transaction's database")); }
        if transaction_scoped && databases.get(&default_database).is_none_or(|database| !database.snapshot().resolves_one_read()) {
            return Err(invalid("transaction-partition-scope", "An index-time query must contain exactly its resolving partition"));
        }
        Ok(Self { default_database, databases: Arc::new(databases), transaction_scoped, archive_history: false, restricted_table: None, runtime: None, ordered_indexes: None, fragmenter: None, fragment_origin: None, read_lease: None, read_view: Arc::default(), delivery_owner: None, statement_residency: None })
    }
    /// Enable explicit positional control history on a dedicated archive reader.
    pub fn with_archive_history(mut self) -> Self {
        self.archive_history = true;
        self
    }

    pub(crate) fn admits_archive_history(&self, name: &QualifiedTable) -> bool {
        self.archive_history && self.restricted_table.is_none()
            && self.read_admission(&name.database).is_ok_and(|admission| admission.is_none())
            && name.database == self.default_database
            && name.table.schema == "public"
            && name.table.table.starts_with("bj_")
    }


    pub fn with_runtime(mut self, runtime: Arc<dyn CatalogRuntime>) -> Self { self.runtime = Some(runtime); self }
    pub fn with_ordered_indexes(mut self, inventory: Arc<dyn OrderedIndexInventory>) -> Self {
        self.ordered_indexes = Some(inventory);
        self
    }
    /// Splits this catalog's scans into fragments wherever `fragmenter` asks.
    pub fn with_fragmenter(mut self, fragmenter: Option<Arc<dyn rtdb_query_scan::ScanFragmenter>>, origin: Option<rtdb_query_scan::FragmentOrigin>) -> Self {
        self.fragmenter = fragmenter;
        self.fragment_origin = origin;
        self
    }
    /// Each statement swaps in its own scanned tables' resident partitions from `residency` before it executes.
    pub fn with_statement_residency(mut self, residency: Arc<dyn StatementResidency>) -> Self {
        self.statement_residency = Some(residency);
        self
    }
    /// Provider requests for this catalog's files begin only while the lease admits them.
    pub fn with_read_lease(mut self, lease: Arc<rtdb_unit_store::ReadLease>) -> Self { self.read_lease = Some(lease); self }
    pub(crate) fn host_clock(&self) -> &'static dyn rtdb_budget::runtime::HostClock {
        self.databases[&self.default_database].snapshot().storage.host_clock()
    }
    pub fn read_lease(&self) -> Option<Arc<rtdb_unit_store::ReadLease>> {
        let cutoff = self.databases.values().flat_map(|database| &database.snapshot().partitions)
            .filter_map(|snapshot| snapshot.read_custody_deadline())
            .chain(self.delivery_owner.as_ref().map(|(_, cutoff)| *cutoff)).min();
        match (self.read_lease.clone(), cutoff) {
            (lease, None) => lease,
            (Some(lease), Some(cutoff)) => Some(lease.earlier(Arc::new(rtdb_unit_store::ReadLease::until(cutoff, self.host_clock())))),
            (None, Some(cutoff)) => Some(Arc::new(rtdb_unit_store::ReadLease::until(cutoff, self.host_clock()))),
        }
    }
    pub(crate) fn database_snapshots(&self) -> impl Iterator<Item = (&String, &DatabaseSnapshot)> {
        self.databases.iter().map(|(name, capture)| (name, capture.snapshot()))
    }
    pub(crate) fn database_snapshots_mut(&mut self) -> impl Iterator<Item = (&String, &mut DatabaseSnapshot)> {
        Arc::make_mut(&mut self.databases).iter_mut().map(|(name, capture)| (name, capture.snapshot_mut()))
    }
    pub(crate) fn database_capture_mut(&mut self, name: &str) -> Option<&mut DatabaseCapture> {
        Arc::make_mut(&mut self.databases).get_mut(name)
    }
    pub fn read_admission(&self, database: &str) -> Result<Option<&ReadAdmission>> {
        Ok(self.database_capture(database)?.admission())
    }
    pub fn require_table_admission(&self, name: &QualifiedTable) -> Result<Option<&ReadAdmission>> {
        let read = self.read_admission(&name.database)?;
        if read.is_some() && !self.permits_table(name) {
            return Err(invalid(
                "scan-iid-scope",
                "The held catalog does not admit this table",
            ));
        }
        Ok(read)
    }
    #[cfg(test)]
    pub(crate) fn shares_database_snapshots(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.databases, &other.databases)
    }
    pub(crate) fn reset_sql_snapshot_view(&mut self) {
        self.read_view = Arc::default();
        self.fragmenter = None;
        self.fragment_origin = None;
    }
    /// Checks the placement that authorized the captured or reconstructed catalog.
    pub fn belongs_to_storage(&self, database: &str, current: &Arc<BufferPool>) -> Result<bool> {
        let captured = self.database(database)?;
        Ok(Arc::ptr_eq(&captured.storage, current))
    }

    pub(crate) async fn held_view(&self) -> Result<Arc<rtdb_unit_store::HeldView>> {
        self.check_view_lease()?;
        self.read_view.get_or_try_init(|| async {
            let storage_and_custody: Vec<_> = self.databases.values().map(DatabaseCapture::snapshot).map(|database| {
                let custody: Vec<_> = database.partitions.iter().map(Snapshot::delivery_custody).collect();
                (Arc::clone(&database.storage), custody)
            }).collect();
            let owners = Arc::new((storage_and_custody, self.delivery_owner.clone()));
            Ok(rtdb_unit_store::HeldView::new(owners))
        }).await.map(Arc::clone)
    }
    pub(crate) fn check_view_lease(&self) -> Result<()> {
        if let Some(lease) = self.read_lease() { lease.check()?; }
        Ok(())
    }
    pub fn database_names(&self) -> impl Iterator<Item = &str> { self.databases.keys().map(String::as_str) }

    /// Lists visible table identities in schema and table order under a name-only reservation.
    pub fn table_names_reserved(&self, database: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_observe::CatalogRows<TableRef>> {
        let overflow = || invalid("catalog-size", "Table identities exceed addressable memory");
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
        let ordinary = self.restricted_table.is_none();
        let stored = snapshot.partitions.iter().filter(move |_| ordinary).flat_map(Snapshot::table_names)
            .filter(|name| !TableRef::retired_owned_schema(&name.schema))
            .map(|name| (name.schema.as_str(), name.table.as_str()));
        let system = rtdb_query_operators::system::DEFINITIONS.iter().filter(move |_| ordinary)
            .map(|definition| -> (&'a str, &'a str) { definition.name() });
        let owned = self.restricted_table.iter()
            .filter(move |(admitted, _)| {
                admitted.database == database && (rtdb_query_operators::system::definition(&admitted.table).is_some()
                    || snapshot.partitions.iter().any(|part| part.contains_table(&admitted.table)))
            })
            .map(|(admitted, _)| (admitted.table.schema.as_str(), admitted.table.table.as_str()));
        Ok(stored.chain(system).chain(owned))
    }

    /// Funds the logical field tree and join scratch for just this table.
    pub fn table_binding_reserved(&self, name: &QualifiedTable, memory: &Arc<MemoryBudget>) -> Result<Option<(TableBinding, Arc<MemoryReservation>)>> {
        if !self.permits_table(name) { return Ok(None); }
        self.binding_reserved(&name.database, &name.table, memory)
    }

    pub(crate) fn binding_reserved(&self, database: &str, table: &TableRef, memory: &Arc<MemoryBudget>) -> Result<Option<(TableBinding, Arc<MemoryReservation>)>> {
        let snapshot = self.database(database)?;
        let overflow = || invalid("catalog-size", "Table metadata allocation exceeds addressable memory");
        let base = [database.len(), table.schema.len(), table.table.len()]
            .into_iter().try_fold(4096usize, |bytes, len| bytes.checked_add(len).ok_or_else(overflow))?;
        let bytes = if let Some(definition) = rtdb_query_operators::system::definition(table) {
            base.checked_add(definition.allocation_bound(database)?).ok_or_else(overflow)?
        } else {
            snapshot.partitions.iter().filter(|part| part.contains_table(table))
                .try_fold(base, |bytes, part| {
                    bytes.checked_add(part.table_schema_allocation_bound(database, table)?).ok_or_else(overflow)
                })?
        };
        let reservation = memory.reserve(bytes)?;
        Ok(self.binding(database, table)?.map(|binding| (binding, reservation)))
    }

    pub(crate) fn catalog_table_oid(&self, database: &str, table: &TableRef) -> Result<Option<i32>> {
        if rtdb_query_operators::system::definition(table).is_some() { return Ok(None); }
        self.database(database)?.table_oid(table)
    }

    /// Reserves schema enumeration and joins before creating the returned table bindings.
    /// Clones of the result share its retained allocation charge.
    pub fn tables_reserved(&self, database: &str, memory: &Arc<MemoryBudget>) -> Result<rtdb_observe::CatalogRows<TableBinding>> {
        let overflow = || invalid("catalog-size", "Table metadata allocation exceeds addressable memory");
        let mut bytes = rtdb_query_operators::system::allocation_bound(database)?;
        for partition in &self.database(database)?.partitions { bytes = bytes.checked_add(partition.schema_allocation_bound(database)?).ok_or_else(overflow)?; }
        let reservation = memory.reserve(bytes)?;
        Ok(rtdb_observe::CatalogRows::new(self.tables(database)?, reservation))
    }
    pub fn database(&self, name: &str) -> Result<&DatabaseSnapshot> {
        Ok(self.database_capture(name)?.snapshot())
    }
    fn database_capture(&self, name: &str) -> Result<&DatabaseCapture> {
        self.databases.get(name).ok_or_else(|| Anomaly::incorrect("xtdb/unknown-db", format!("Unknown database: {name}")))
    }
    pub(crate) fn admits_range_event_positions(&self, name: &QualifiedTable) -> bool {
        matches!(&self.restricted_table,
            Some((table, None)) if table == name)
    }
    pub(crate) fn ranked_candidates(&self, name: &QualifiedTable) -> Option<&CandidateIids> {
        match self.restricted_table.as_ref() {
            Some((table, Some(iids))) if table == name => Some(iids),
            _ => None,
        }
    }
    pub(crate) fn permits_table(&self, name: &QualifiedTable) -> bool {
        match &self.restricted_table {
            Some((admitted, _)) => admitted == name,
            None => !TableRef::retired_owned_schema(&name.table.schema),
        }
    }
    fn binding(&self, database: &str, table: &TableRef) -> Result<Option<TableBinding>> {
        let name = QualifiedTable { database: database.to_owned(), table: table.clone() };
        if !self.permits_table(&name) { return Ok(None); }
        let snapshots = &self.database(database)?.partitions;
        let mut binding = TableBinding::new(name, None, Default::default());
        if let Some(definition) = rtdb_query_operators::system::definition_for(binding.source()) {
            return Ok(Some(definition.binding(database)));
        }
        if !snapshots.iter().any(|snapshot| snapshot.contains_table(table)) { return Ok(None); }
        let mut columns: Option<StructFields<LogicalType>> = None;
        let oid = self.database(database)?.table_oid(table)?;
        for snapshot in snapshots {
            if !snapshot.contains_table(table) { continue; }
            let next = snapshot.column_types(table);
            columns = Some(match columns { Some(previous) => rtdb_format::relation_types::merge_column_types(&previous, &next), None => next });
        }
        let mut columns = columns.unwrap_or_default();
        if self.admits_archive_history(&binding.name) {
            for col in [rtdb_format::SystemColumn::ArchiveTxFrom, rtdb_format::SystemColumn::ArchiveTxTo] {
                columns.insert(col.name().into(), col.logical_type().expect("archive columns have fixed types"));
            }
        }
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
        if let Some((admitted, _)) = &self.restricted_table {
            return if admitted.database == database {
                Ok(self.table(admitted)?.into_iter().collect())
            } else {
                Ok(Vec::new())
            };
        }
        let names = self.table_name_sources(database)?.collect::<BTreeSet<_>>();
        names.into_iter().map(|(schema, table)| {
            self.binding(database, &TableRef::new(schema, table))?.ok_or_else(|| invalid("missing-table", "Enumerated table has no binding"))
        }).collect()
    }
    fn transaction_scoped(&self) -> bool { self.transaction_scoped }
}

fn include_table_oid(oid: &mut Option<i32>, snapshot: &Snapshot, table: &TableRef) -> Result<()> {
    if let Some(entry) = snapshot.table_entry(table) {
        let next = entry.oid as i32;
        if oid.is_some_and(|previous| previous != next) {
            return Err(Anomaly::fault("rtdb.query/partition-table-oid", "Partition catalogs disagree on table OID"));
        }
        *oid = Some(next);
    }
    Ok(())
}

impl CatalogSnapshot {
    /// Whether `database` lists `table` among the relations `table_name_sources` enumerates.
    fn lists_relation(&self, database: &str, snapshot: &DatabaseSnapshot, table: &TableRef) -> bool {
        let stored = || snapshot.partitions.iter().any(|partition| partition.contains_table(table));
        let system = rtdb_query_operators::system::definition(table).is_some();
        match &self.restricted_table {
            Some((admitted, _)) => admitted.database == database && admitted.table == *table && (system || stored()),
            None => system || !TableRef::retired_owned_schema(&table.schema) && stored(),
        }
    }

    /// The pg_catalog OID of a relation `database` lists.
    fn relation_oid_in(snapshot: &DatabaseSnapshot, table: &TableRef) -> Result<i32> {
        let mut oid = None;
        if rtdb_query_operators::system::definition(table).is_none() {
            for partition in &snapshot.partitions {
                if partition.contains_table(table) { include_table_oid(&mut oid, partition, table)?; }
            }
        }
        Ok(rtdb_value::pg::pg_table_oid(oid, table))
    }
}

impl rtdb_expr::PgCatalogLookup for CatalogSnapshot {
    fn relations(&self, allocation: &rtdb_budget::allocation::AllocationScope, visit: &mut dyn FnMut(i32, &TableRef) -> Result<()>) -> Result<()> {
        for (name, database) in self.database_snapshots() {
            let mut bytes = rtdb_query_operators::system::allocation_bound(name)?;
            for partition in &database.partitions { bytes = bytes.checked_add(partition.schema_allocation_bound(name)?).ok_or_else(|| invalid("catalog-size", "Relation lookup exceeds addressable memory"))?; }
            allocation.reserve(bytes)?;
            for table in self.tables(name)? { visit(rtdb_value::pg::pg_table_oid(table.oid, &table.name.table), &table.name.table)?; }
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
        found.map(|table| rtdb_expr::format_relation_name(&table, allocation)).transpose()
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

#[derive(Clone)]
pub struct QueryContext {
    pub catalog: CatalogSnapshot,
    pub memory: Arc<MemoryBudget>,
    pub current_time: rtdb_value::instant_text::Instant,
    pub timezone: String,
    pub session_env: Arc<rtdb_expr::SessionEnv>,
    pub statement_instant: rtdb_expr::StatementInstant,
    pub(crate) entropy: Option<Arc<dyn rtdb_effects::Entropy>>,
    pub(crate) monotonic: Option<Arc<dyn rtdb_effects::Monotonic>>,
    pub options: QueryOptions,
    pub cancellation: CancellationToken,
    pub(crate) owner_cancellation: CancellationToken,
    pub(crate) spill: Arc<SpillRegion>,
    pub(crate) tracing: QueryTracing,
    pub(crate) operator_root: Option<Arc<Self>>,
    pub(crate) read_basis: Option<Arc<crate::settings::ReadBasis>>,
    pub(crate) snapshot_admission: Option<Arc<dyn crate::settings::SnapshotAdmission>>,
    pub(crate) snapshot_tokens: Option<Arc<crate::settings::SnapshotTokenIssuer>>,
    pub(crate) indexes: Arc<[Arc<dyn crate::IndexAccess>]>,
    pub(crate) query_cpu: Option<Arc<crate::QueryCpu>>,
    pub(crate) claim_reads: Option<Arc<rtdb_keys::claim_reads::ClaimReads>>,
    plaintext: Option<Arc<PlaintextView>>,
    delivery_guard: Option<Arc<dyn QueryDeliveryGuard>>,
    label_filter: Option<Arc<crate::LabelFilter>>,
    cell_opener: Option<Arc<dyn crate::CellOpener>>,
}

fn default_server_identity() -> rtdb_expr::ServerIdentity {
    let raw = rtdb_budget::version::runtime_version();
    let engine_version = match rtdb_budget::version::runtime_revision() {
        Some(revision) => format!("XTDB @ {raw} [{revision}]"),
        None => format!("XTDB @ {raw}"),
    };
    rtdb_expr::ServerIdentity {
        version: format!("PostgreSQL 16 (XTDB {raw})"),
        version_num: "160000".into(),
        engine_version,
        raw_version: raw.into(),
    }
}

fn default_session_env(timezone: &str, database: &str) -> Result<Arc<rtdb_expr::SessionEnv>> {
    let zone = rtdb_value::zone::ZoneId::parse(timezone)
        .unwrap_or_else(|_| rtdb_value::zone::ZoneId::utc());
    let session_memory = MemoryBudget::new(32 << 20);
    rtdb_expr::SessionEnv::new(
        zone,
        rtdb_expr::DeclaredLocale::root(),
        "xtdb",
        database,
        vec!["public".into()],
        default_server_identity(),
        &session_memory,
    )
}

#[async_trait::async_trait]
pub trait QueryDeliveryGuard: Send + Sync {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()>;
    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_keys::plaintext_delivery::ReleasePermit>> {
        self.check(cancellation).await?;
        Ok(None)
    }
}

impl QueryContext {
    pub fn new(catalog: CatalogSnapshot, memory: Arc<MemoryBudget>, current_time: impl Into<rtdb_value::instant_text::Instant>, timezone: impl Into<String>, options: QueryOptions, parent_cancellation: &CancellationToken) -> Result<Arc<Self>> {
        Self::with_owner(catalog, memory, current_time, timezone, options, parent_cancellation, parent_cancellation)
    }
    /// Both cancellation sources end active pulls; cancelling a cursor leaves either parent unchanged.
    /// The query holds a child of each, so its per-row checks never contend on a token every query shares.
    pub fn with_owner(catalog: CatalogSnapshot, memory: Arc<MemoryBudget>, current_time: impl Into<rtdb_value::instant_text::Instant>, timezone: impl Into<String>, options: QueryOptions, parent_cancellation: &CancellationToken, owner_cancellation: &CancellationToken) -> Result<Arc<Self>> {
        if options.batch_rows == 0 || options.list_batch_rows == 0 || options.sort_memory_bytes == 0 {
            return Err(invalid("invalid-options", "Batch rows and sort bytes must be positive"));
        }
        let _ = catalog.database(&catalog.default_database)?;
        let spill = Arc::new(SpillRegion::new(options.spill_limit_bytes)?);
        let current_time = current_time.into();
        let timezone = timezone.into();
        let session_env = default_session_env(&timezone, &catalog.default_database)?;
        let statement_instant = rtdb_expr::StatementInstant::observed_instant(current_time, None);
        Ok(Arc::new(Self { catalog, memory, current_time, timezone, session_env, statement_instant, entropy: None, monotonic: None, options, cancellation: parent_cancellation.child_token(), owner_cancellation: owner_cancellation.child_token(), spill, tracing: QueryTracing::default(), operator_root: None, read_basis: None, snapshot_admission: None, snapshot_tokens: None, indexes: Arc::from(Vec::new()), query_cpu: None, claim_reads: None, plaintext: None, delivery_guard: None, label_filter: None, cell_opener: None }))
    }

    pub fn with_session_env(mut self: Arc<Self>, session_env: Arc<rtdb_expr::SessionEnv>) -> Arc<Self> {
        let context = Arc::make_mut(&mut self);
        context.timezone = session_env.timezone_str().to_owned();
        context.session_env = session_env;
        self
    }

    pub fn with_timezone(mut self: Arc<Self>, timezone: impl Into<String>) -> Result<Arc<Self>> {
        Arc::make_mut(&mut self).set_timezone(timezone.into())?;
        Ok(self)
    }

    pub fn with_statement_instant(mut self: Arc<Self>, instant: rtdb_expr::StatementInstant) -> Arc<Self> {
        let context = Arc::make_mut(&mut self);
        context.current_time = instant.as_instant();
        context.statement_instant = instant;
        self
    }

    pub fn with_effects(
        mut self: Arc<Self>,
        entropy: Option<Arc<dyn rtdb_effects::Entropy>>,
        monotonic: Option<Arc<dyn rtdb_effects::Monotonic>>,
    ) -> Arc<Self> {
        let context = Arc::make_mut(&mut self);
        context.entropy = entropy;
        context.monotonic = monotonic;
        self
    }

    pub(crate) fn set_timezone(&mut self, timezone: String) -> Result<()> {
        if self.timezone != timezone {
            let zone = rtdb_value::zone::ZoneId::parse(&timezone)
                .unwrap_or_else(|_| rtdb_value::zone::ZoneId::utc());
            let session_memory = MemoryBudget::new(32 << 20);
            self.session_env = self.session_env.with_timezone(zone, &session_memory)?;
            self.timezone = timezone;
        }
        Ok(())
    }

    pub(crate) fn set_current_time(&mut self, current_time: rtdb_value::instant_text::Instant, pinned: bool) {
        self.current_time = current_time;
        self.statement_instant = if pinned {
            rtdb_expr::StatementInstant::pinned(current_time)
        } else {
            rtdb_expr::StatementInstant::observed_instant(current_time, None)
        };
    }

    pub fn with_delivery_owner(mut self: Arc<Self>, owner: Arc<dyn Send + Sync>, deadline: Instant) -> Arc<Self> {
        let catalog = &mut Arc::make_mut(&mut self).catalog;
        catalog.delivery_owner = Some((owner, deadline));
        catalog.read_view = Arc::default();
        self
    }

    pub fn with_delivery_guard(mut self: Arc<Self>, guard: Arc<dyn QueryDeliveryGuard>) -> Arc<Self> {
        Arc::make_mut(&mut self).delivery_guard = Some(guard);
        self
    }

    pub fn with_claim_reads(mut self: Arc<Self>, reads: Option<Arc<rtdb_keys::claim_reads::ClaimReads>>) -> Arc<Self> {
        Arc::make_mut(&mut self).claim_reads = reads;
        self
    }
    pub fn execution_observer(&self) -> Option<&Arc<dyn rtdb_observe::ExecutionObserver>> { self.tracing.observer.as_ref() }
    /// Applies only to cursors opened from this context; existing cursors retain their original observer.
    pub fn with_observer(mut self: Arc<Self>, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>) -> Arc<Self> {
        Arc::make_mut(&mut self).tracing.observer = observer;
        self
    }
    /// Scans opened from this context consult these before opening; see `IndexAccess`.
    pub fn with_indexes(mut self: Arc<Self>, indexes: Arc<[Arc<dyn crate::IndexAccess>]>) -> Arc<Self> {
        Arc::make_mut(&mut self).indexes = indexes;
        self
    }
    /// Applies explicit span parentage to subsequently opened executions without thread-local context.
    pub fn with_tracer(mut self: Arc<Self>, tracer: Option<Arc<dyn rtdb_observe::Tracer>>, parent: Option<rtdb_observe::SpanContext>) -> Arc<Self> {
        let tracing = &mut Arc::make_mut(&mut self).tracing;
        tracing.tracer = tracer;
        tracing.parent = parent;
        self
    }

    pub fn start_preparation_span(&self, name: &'static str) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        self.tracing.query_tracer()?.start(self.tracing.parent, name, &[])
    }

    pub fn with_application_name(mut self: Arc<Self>, name: Option<&str>) -> Arc<Self> {
        if rtdb_observe::storage_trace::trace().is_some_and(|trace| trace.point_selects_application(name)) || self.tracing.query_tracer().is_some() {
            let application_name = name.and_then(|name| {
                let reservation = self.memory.reserve(name.len().checked_add(64)?).ok()?;
                Some((Arc::from(name), reservation))
            });
            Arc::make_mut(&mut self).tracing.application_name = application_name;
        }
        self
    }


    /// Scans opened from this context drop the row versions of `filter`'s governed tables whose label it does not read.
    pub fn with_label_filter(mut self: Arc<Self>, filter: crate::LabelFilter) -> Arc<Self> {
        Arc::make_mut(&mut self).label_filter = Some(Arc::new(filter));
        self
    }
    /// Scans opened from this context pass each row version of `opener`'s governed tables through it before yielding it.
    pub fn with_cell_opener(mut self: Arc<Self>, opener: Arc<dyn crate::CellOpener>) -> Arc<Self> {
        Arc::make_mut(&mut self).cell_opener = Some(opener);
        self
    }
    /// The opener governing `table`, with the columns beyond the scan's own that it needs.
    /// Whether or not one governs `table`, the scan drops the protected versions of the custody groups its read revoked.
    pub(crate) fn cell_opener(&self, table: &QualifiedTable) -> Option<(Vec<String>, Arc<dyn crate::CellOpener>)> {
        crate::cell_opener::revoked_custody(&self.catalog, table, self.cell_opener.clone())
    }
    pub(crate) fn label_filter(&self, table: &QualifiedTable) -> Option<(&str, &Arc<crate::LabelFilter>)> {
        let filter = self.label_filter.as_ref()?;
        Some((filter.column(table)?, filter))
    }

    pub fn with_query_cpu(mut self: Arc<Self>, counter: Option<Arc<crate::QueryCpu>>) -> Arc<Self> {
        if let Some(counter) = counter { Arc::make_mut(&mut self).query_cpu = Some(counter); }
        self
    }


    /// Restricts an ordinary ranked verifier to one visible table and its funded candidate IIDs.
    /// Requires a catalog without any prior relation selection.
    pub fn for_ranked_candidates(self: Arc<Self>, table: QualifiedTable, iids: CandidateIids) -> Result<Arc<Self>> {
        if self.catalog.restricted_table.is_some() || !self.catalog.permits_table(&table) {
            return Err(invalid("scan-iid-scope", "Ranked candidates require an ordinary table in the held catalog"));
        }
        Ok(self.with_table_selection(table, Some(iids)))
    }

    pub(crate) fn for_evidence_table(self: Arc<Self>, table: QualifiedTable) -> Arc<Self> {
        self.with_table_selection(table, None)
    }

    fn with_table_selection(mut self: Arc<Self>, table: QualifiedTable, selection: Option<CandidateIids>) -> Arc<Self> {
        let context = Arc::make_mut(&mut self);
        context.catalog.restricted_table = Some((table, selection));
        context.catalog.runtime = None;
        context.catalog.fragmenter = None;
        context.indexes = Default::default();
        self
    }


    pub(crate) fn indexes_for<'a>(&'a self, database: &str, partition: &Snapshot) -> Result<crate::accelerate::IndexSet<'a>> {
        let captured = self.catalog.read_admission(database)?.is_some();
        let indexes = if partition.trie_catalog().fork_capped() { &[][..] } else { &self.indexes[..] };
        Ok(crate::accelerate::IndexSet { indexes, captured })
    }

    /// Holds the selected catalogs from before the first read through answer production.
    pub async fn reading<T>(self: &Arc<Self>, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        // Each wrapper below moves `work`; boxing it first keeps those moves pointer-sized.
        let work = Box::pin(work);
        self.check_cancelled()?;
        let view = self.owner_cancellation.run_until_cancelled(
            self.cancellation.run_until_cancelled(self.catalog.held_view()),
        ).await.flatten().ok_or_else(cancelled)??;
        let lease = self.catalog.read_lease();
        let work = rtdb_unit_store::IoRegion::retaining(self.clone(), rtdb_unit_store::IoRegion::leased(lease.clone(), work));
        let plaintext = self.plaintext.clone().unwrap_or_else(|| PlaintextView::new(Arc::clone(&self.memory), self.catalog.host_clock()));
        let work = plaintext.reading(async {
            for partition in self.catalog.database_snapshots().flat_map(|(_, database)| &database.partitions) {
                if let Some(read) = partition.certified_read() {
                    PlaintextView::track_certified_read(read)?;
                }
            }
            let work = self.owner_cancellation.run_until_cancelled(self.cancellation.run_until_cancelled(work));
            let answer = if let Some(lease) = lease {
                lease.run_before_cutoff(self.catalog.host_clock(), work).await?
            } else {
                work.await
            }.flatten().ok_or_else(cancelled)??;
            self.grant_delivery(&plaintext).await?;
            Ok(answer)
        });
        rtdb_unit_store::IoRegion::reading(view, work).await
    }

    /// Attach the exact catalog used by a read-only action to its answer transport.
    pub async fn retain_delivery_cut(&self, cutoff: Arc<rtdb_unit_store::ReadLease>) -> Result<()> {
        self.check_cancelled()?;
        let catalog = self.catalog.read_lease().ok_or_else(|| Anomaly::new(
            AnomalyCategory::Unavailable, "rtdb.query/no-delivery-lease", "The answer has no protected catalog lease",
        ))?;
        let lease = catalog.earlier(cutoff);
        lease.check()?;
        let view = self.catalog.held_view().await?;
        for partition in self.catalog.database_snapshots().flat_map(|(_, database)| &database.partitions) {
            if let Some(read) = partition.certified_read() {
                PlaintextView::track_certified_read(read)?;
            }
        }
        PlaintextView::track_protected_cut(view, lease)
    }

    /// This context with the stored tables in `scans` made resident by the catalog's statement residency, if it has one.
    pub(crate) async fn resident_for(mut self: Arc<Self>, scans: &[&TableBinding]) -> Result<Arc<Self>> {
        let Some(residency) = self.catalog.statement_residency.clone() else { return Ok(self); };
        let mut tables: BTreeMap<&str, Vec<TableRef>> = BTreeMap::new();
        for scan in scans {
            let name = &scan.name;
            if !self.catalog.databases.contains_key(&name.database)
                || matches!(name.table.schema.as_str(), "xt" | "information_schema" | "pg_catalog") {
                continue;
            }
            tables.entry(name.database.as_str()).or_default().push(name.table.clone());
        }
        if tables.is_empty() { return Ok(self); }
        let mut resident = Vec::with_capacity(tables.len());
        for (database, tables) in tables {
            self.check_cancelled()?;
            resident.push((database, residency.resident(database, &tables).await?));
        }
        let catalog = &mut Arc::make_mut(&mut self).catalog;
        for (database, partitions) in resident {
            let Some(partitions) = partitions else { continue };
            if let Some(capture) = catalog.database_capture_mut(database) { capture.set_reads(partitions.into_reads()); }
        }
        catalog.read_view = Arc::default();
        Ok(self)
    }

    pub fn with_plaintext(mut self: Arc<Self>) -> Arc<Self> {
        if self.plaintext.is_none() {
            let view = PlaintextView::new(Arc::clone(&self.memory), self.catalog.host_clock());
            Arc::make_mut(&mut self).plaintext = Some(view);
        }
        self
    }

    pub async fn delivery_grant(self: &Arc<Self>) -> Result<PlaintextDelivery> {
        let plaintext = self.plaintext.clone().unwrap_or_else(|| PlaintextView::new(Arc::clone(&self.memory), self.catalog.host_clock()));
        let view = self.catalog.held_view().await?;
        let lease = self.catalog.read_lease();
        let work = rtdb_unit_store::IoRegion::leased(lease.clone(), self.grant_delivery(&plaintext));
        let grant = rtdb_unit_store::IoRegion::reading(view.clone(), work).await?;
        Ok(grant.holding(view, lease))
    }

    async fn grant_delivery(&self, plaintext: &PlaintextView) -> Result<PlaintextDelivery> {
        self.check_cancelled()?;
        let mut grant = self.owner_cancellation.run_until_cancelled(
            self.cancellation.run_until_cancelled(plaintext.grant()),
        ).await.flatten().ok_or_else(cancelled)??;
        if let Some(guard) = &self.delivery_guard
            && let Some(permit) = self.owner_cancellation.run_until_cancelled(guard.release_permit(&self.cancellation))
                .await.ok_or_else(cancelled)??
        {
            grant = grant.with_release_permit(permit);
        }
        self.catalog.check_view_lease()?;
        self.check_cancelled()?;
        grant.check()?;
        Ok(grant)
    }

    /// An idle transport must release buffered results and their ordered catalog hold by this cutoff.
    pub fn retention_deadline(&self) -> Option<Instant> {
        self.catalog.read_lease().and_then(|lease| lease.provider_cutoff())
    }

    pub async fn retain_wire_scope(&self, until: Instant) -> Result<()> {
        if self.catalog.read_lease().is_some_and(|lease| {
            lease.local_cutoff(self.catalog.host_clock()).map_or(true, |cutoff| cutoff < until)
        }) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/unretained",
                "The catalog lease cannot cover the exact read scope"));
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

    pub fn entropy(&self) -> Option<&dyn rtdb_effects::Entropy> { self.entropy.as_deref() }
    pub fn monotonic(&self) -> Option<&dyn rtdb_effects::Monotonic> { self.monotonic.as_deref() }

    pub fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() || self.owner_cancellation.is_cancelled() { return Err(cancelled()); }
        Ok(())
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
    pub fn snapshot_token(&self) -> Option<&str> { self.read_basis.as_ref().and_then(|basis| basis.token.as_deref()) }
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

impl rtdb_query_columnar::BatchWork for QueryContext {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> { self.check_cancelled() }
}

impl rtdb_query_columnar::keys::KeyWork for QueryContext {
    fn timezone(&self) -> &str { &self.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_expr::sql_eq_in_timezone(left, right, &self.timezone, scope)
    }
}

pub(crate) fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/query-cancelled", "Query execution was cancelled") }

#[derive(Clone)]
pub(crate) struct Execution {
    pub context: Arc<QueryContext>,
    pub parameters: Arc<rtdb_query_functions::parameters::BoundParameters>,
    pub outer: Arc<OuterRows>,
    pub bindings: Option<Arc<crate::materialized::BindingScope>>,
    pub analysis: Option<Arc<crate::analysis::AnalysisNode>>,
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

    pub(crate) async fn bind(&self, execution: &Execution, batch: Arc<rtdb_query_columnar::ColumnBatch>, row: usize) -> Result<Execution> {
        let outer_input = OuterInput { batch, row };
        let schema = self.schema.schema();
        let memory = &execution.context.memory;
        let scope = execution.scope()?;
        let size_error = || invalid("parameter-count", "Apply parameters exceed addressable memory");
        let parent_types = execution.parameters.types();
        let width = if self.types.get().is_none() {
            Some(self.arguments.iter().try_fold(parent_types.len(), |count, (index, _)| {
                index.checked_add(1).map(|next| count.max(next))
                    .ok_or_else(|| invalid("parameter-count", "Apply parameter index overflow"))
            })?)
        } else {
            None
        };
        let slots = self.arguments.len().checked_mul(std::mem::size_of::<(usize, OverlayValue)>()).ok_or_else(size_error)?;
        let draft = if let Some(width) = width {
            let inline = width.checked_mul(std::mem::size_of::<LogicalType>())
                .and_then(|bytes| bytes.checked_add(slots)).ok_or_else(size_error)?;
            let bound = parent_types.iter().try_fold(inline, |bytes, ty| {
                bytes.checked_add(ty.retained_bytes()?).ok_or_else(size_error)
            })?;
            let types_scope = scope.scratch();
            types_scope.reserve(bound - slots)?;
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
                types[*index] = execution.expression_type(types_scope, expression, schema)?;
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
    pub fn projection_inputs(&self) -> rtdb_query_functions::ProjectionInputs<'_> {
        rtdb_query_functions::ProjectionInputs {
            parameters: &self.parameters,
            work: self.context.as_ref(),
            session: &self.context.session_env,
            instant: self.context.statement_instant,
        }
    }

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
    pub fn expression_type(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema) -> Result<LogicalType> {
        self.expressions().expression_type(scope, expression, schema)
    }
    pub async fn evaluate(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &rtdb_plan::Schema, row: &[Value]) -> Result<Value> {
        self.expressions().evaluate(scope, expression, schema, row).await
    }
    pub fn prepare_expression<'a>(&self, expression: &'a rtdb_plan::Expr, schema: &'a rtdb_plan::Schema, scope: &rtdb_budget::allocation::AllocationScope) -> Result<rtdb_expr::ExpressionInvocation<'a>> {
        self.expressions().prepare_expression(expression, schema, scope)
    }
    pub async fn evaluate_invocation(&self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>, row: &[Value]) -> Result<Value> {
        self.expressions().evaluate_invocation(scope, invocation, row).await
    }
    pub async fn evaluate_invocation_row(
        &self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>,
        row: rtdb_expr::ExpressionRow<'_>,
    ) -> Result<Value> {
        self.expressions().evaluate_invocation_row(scope, invocation, row).await
    }
    pub async fn evaluate_list_invocation(&self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>, row: rtdb_expr::ExpressionRow<'_>) -> Result<rtdb_expr::EvaluatedList> {
        self.expressions().evaluate_list_invocation(scope, invocation, row).await
    }
    pub async fn open_list(&self, expression: rtdb_plan::Expr, page_rows: Option<std::num::NonZeroUsize>) -> Result<crate::list::ListCursor> {
        let execution = self.clone();
        let context = Arc::clone(&self.context);
        let stream = async_stream::try_stream! {
            let scope = execution.scope()?;
            let schema = rtdb_plan::Schema::default();
            scope.reserve(execution.outer.len.checked_mul(std::mem::size_of::<rtdb_expr::OuterRow<'_>>()).ok_or_else(|| crate::invalid("outer-size", "Outer row bindings exceed addressable memory"))?)?;
            let outer_rows = execution.outer.expression_rows();
            let inputs = ExpressionInputs { parameters: &execution.parameters, outer: &execution.outer };
            let statement = rtdb_expr::StatementEnv::pure(
                &execution.context.session_env,
                execution.context.statement_instant,
                &scope,
            )
            .with_effects(execution.context.entropy(), execution.context.monotonic());
            let eval = rtdb_expr::EvalContext::new(&statement)
                .with_parameters(rtdb_expr::Parameters::Lookup(&inputs))
                .with_parameter_types(Some(execution.parameters.types()))
                .with_outer_rows(&outer_rows)
                .with_snapshot_token(execution.context.snapshot_token())
                .with_catalog(Some(&execution.context.catalog));
            let invocation = rtdb_expr::ExpressionInvocation::prepare(&expression, &schema, &eval)?;
            let page_rows = page_rows.map_or(execution.context.options.list_batch_rows,std::num::NonZeroUsize::get);
            let list = invocation.open_list(&[], &eval, page_rows).await?;
            match list.into_indexed() {
                Ok(batches) => yield crate::list::ListEvent::Opened(Some(batches)),
                Err(mut list) => {
                    yield crate::list::ListEvent::Opened(None);
                    while let Some(batch) = list.next_batch().await? {
                        yield crate::list::ListEvent::Batch(batch);
                    }
                }
            };
        };
        crate::list::ListCursor::open(Box::pin(stream), context).await
    }
}

#[cfg(test)]
mod apply_argument_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use rtdb_expr::ParameterLookup;
    use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema};
    use rtdb_value::logical::ScalarType;

    fn execution() -> Execution {
        let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let memory = MemoryBudget::new(1 << 24);
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(0), "UTC", QueryOptions::default(), &CancellationToken::new()).unwrap();
        let parameters = rtdb_query_functions::parameters::BoundParameters::infer(vec![Value::I64(7), Value::I64(8)], &memory).unwrap();
        Execution {
            context,
            parameters: Arc::new(parameters),
            outer: OuterRows::empty(&memory).unwrap(),
            bindings: None,
            analysis: None,
        }
    }

    fn input(id: u32, values: Vec<i64>, memory: &Arc<MemoryBudget>) -> (Arc<RuntimeSchema>, Arc<rtdb_query_columnar::ColumnBatch>) {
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
        let batch = rtdb_columnar::OwnedBatch::new(record, memory).unwrap();
        (
            RuntimeSchema::fixed(&schema, memory).unwrap(),
            Arc::new(rtdb_query_columnar::ColumnBatch::from_owned(batch).unwrap()),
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
        assert_eq!(error.code, "xtdb.expression/division-by-zero");
        assert!(arguments.types.get().is_none());
        let error = arguments.bind(&execution, page, 1).await.err().unwrap();
        assert_eq!(error.code, "rtdb.expr/missing-column");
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
        let scope = child.scope().unwrap();
        let inputs = ExpressionInputs { parameters: &child.parameters, outer: &child.outer };
        assert_eq!(inputs.correlated_value(0, 0, Some(&scope)).unwrap(), Some(Value::I64(3)));
        assert_eq!(inputs.correlated_value(1, 0, Some(&scope)).unwrap(), Some(Value::I64(2)));
        assert_eq!(inputs.correlated_value(2, 0, Some(&scope)).unwrap(), None);
        drop((child, schema));
        assert!(parent_page_owner.upgrade().is_none());
        assert!(parent_schema_owner.upgrade().is_none());
    }
}




#[test]
fn outer_bindings_past_addressable_memory_are_a_program_limit() {
    let error = outer_bindings_size();
    assert_eq!(error.code, "rtdb.query/expression-size");
    assert!(error.is(rtdb_value::error::AnomalyKind::ProgramLimitExceeded));
}

#[cfg(test)]
#[tokio::test]
async fn held_view_releases_live_snapshot_memory_while_retaining_delivery_custody() -> Result<()> {
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_fold_persisted::inventory::TrieCatalog;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_fold_persisted::table_catalog::TableCatalog;
    use rtdb_value::{time::Interval, ordered::StructFields, position::{TransactionKey, TxId}, value::Value};

    let memory = MemoryBudget::new(4 << 20);
    let base = Snapshot::new(
        Arc::new(TrieCatalog::default()),
        Arc::new(TableCatalog::default()),
        Arc::new(LiveIndex::new(None, Default::default())), rtdb_testkit::keys::lineage_keys(),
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
    let read_permit = Arc::new(());
    let delivery_owner = Arc::new(());
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), live, rtdb_testkit::keys::lineage_keys())
        .with_catalog_read(Arc::clone(&catalog_permit) as Arc<dyn std::any::Any + Send + Sync>)
        .with_read_custody(Arc::clone(&read_permit) as Arc<dyn std::any::Any + Send + Sync>, deadline.into_std());
    assert!(memory.used_bytes() > 0);

    let storage = Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
    let mut catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::from_read(
        rtdb_testkit::snapshot::over_bare_snapshot(snapshot),
        Arc::clone(&storage),
        crate::open_source,
    ))]), false)?;
    catalog.delivery_owner = Some((Arc::clone(&delivery_owner) as Arc<dyn Send + Sync>, deadline.into_std()));

    let held = catalog.held_view().await?;
    drop(catalog);

    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(Arc::strong_count(&catalog_permit), 2);
    assert_eq!(Arc::strong_count(&read_permit), 2);
    assert_eq!(Arc::strong_count(&delivery_owner), 2);
    assert_eq!(Arc::strong_count(&storage), 2);

    drop(held);
    assert_eq!(Arc::strong_count(&catalog_permit), 1);
    assert_eq!(Arc::strong_count(&read_permit), 1);
    assert_eq!(Arc::strong_count(&delivery_owner), 1);
    assert_eq!(Arc::strong_count(&storage), 1);
    Ok(())
}

#[cfg(test)]
mod accelerator_tests {
    use rtdb_columnar::object_keys::TrieKey;
    use rtdb_fold_persisted::inventory::{CatalogTrie, TrieCatalog};
    use rtdb_fold_persisted::PartitionState;
    use rtdb_value::coord::Version;

    use super::*;

    struct Index;

    #[async_trait::async_trait]
    impl crate::IndexAccess for Index {
        fn serves(&self, _: &crate::IndexAsk<'_>) -> crate::IndexSupport { crate::IndexSupport::Snapshot }
        async fn narrow<'a>(&'a self, _: crate::ScanRequest<'a>, _: &crate::IndexAsk<'_>) -> Result<Option<crate::Narrowing<'a>>> { Ok(None) }
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    fn view(capped: &[bool]) -> Arc<TrieCatalog> {
        let tries = capped.iter().zip(1..).map(|(capped, through)| {
            CatalogTrie::notification(TrieKey::l0(Version(through)).unwrap(), 0, None).unwrap().with_fork_cap(capped.then_some(Timestamp(5)))
        });
        Arc::new(TrieCatalog::default().with_live_tries(docs(), tries, Timestamp(10)).unwrap())
    }

    fn context(partitions: Vec<Snapshot>) -> Arc<QueryContext> {
        let storage = Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let reads = partitions.into_iter().map(rtdb_testkit::snapshot::over_bare_snapshot).collect();
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(reads, storage, crate::open_source))]), false).unwrap();
        QueryContext::new(catalog, MemoryBudget::new(1 << 20), Timestamp(10), "UTC", QueryOptions::default(), &CancellationToken::new()).unwrap()
            .with_indexes(Arc::from([Arc::new(Index) as Arc<dyn crate::IndexAccess>]))
    }

    #[test]
    fn a_partitions_indexes_return_once_its_capped_files_are_gone_while_another_partition_is_still_capped() {
        let empty = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap().value().snapshot();
        let (first, second) = (empty.clone().with_trie_catalog(view(&[true, false])), empty.with_trie_catalog(view(&[true, true])));
        let before = context(vec![first.clone(), second.clone()]);
        assert_eq!(before.indexes_for("xtdb", &first).unwrap().indexes.len(), 0, "a capped partition reads without its indexes");
        assert_eq!(first.trie_catalog().restoring_indexes().table(&docs()), 1);

        let first = first.with_trie_catalog(view(&[false, false]));
        let after = context(vec![first.clone(), second.clone()]);
        assert_eq!(after.indexes_for("xtdb", &first).unwrap().indexes.len(), 1, "the rewritten partition has its indexes back");
        assert_eq!(after.indexes_for("xtdb", &second).unwrap().indexes.len(), 0, "the other partition waits for its own rewrites");
        assert!(first.trie_catalog().restoring_indexes().is_empty());
        assert_eq!(second.trie_catalog().restoring_indexes().remaining(), 2);
    }

    /// Home's state read as two shares beside shard 1's (SHARD-v1 §4): a listing reads each shard's state once.
    #[test]
    fn a_read_across_shards_lists_each_shard_s_state_once_and_one_shard_lists_every_partition() {
        let empty = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys()).unwrap().value().snapshot();
        let (home, shard) = (empty.clone().with_trie_catalog(view(&[false])), empty.with_trie_catalog(view(&[false, false])));
        let read = |snapshot: &Snapshot| rtdb_testkit::snapshot::over_bare_snapshot(snapshot.clone());
        let share = |placed: bool, home: bool| PartitionShare::Shard { placed: placed.then(|| (Iid([0; 16]), Iid([0xff; 16]))), home };
        let storage = Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let sharded = DatabaseSnapshot::sharded(vec![
            (read(&home), share(true, false)), (read(&home), share(false, true)), (read(&shard), share(true, false)),
        ], Arc::clone(&storage), crate::open_source);
        assert_eq!(sharded.partitions().len(), 3);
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
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;
    use std::collections::BTreeMap;

    assert_eq!(crate::QueryOptions::default().spill_limit_bytes, crate::QueryOptions::UNLIMITED_SPILL);
    for cancel_owner in [false, true] {
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source))]), false)?;
        let parent = CancellationToken::new();
        let owner = CancellationToken::new();
        let memory = MemoryBudget::new(1 << 20);
        let context = QueryContext::with_owner(catalog, Arc::clone(&memory), rtdb_value::timestamp::Timestamp(0), "UTC",
            QueryOptions::default(), &parent, &owner)?;
        let execution = context.execution_child();
        let mut writer = context.spill.create()?;
        writer.write_frame(b"first")?;
        writer.write_frame(&[0])?;
        let file = writer.finish()?;
        let mut reader = execution.spill_reader(&file)?;
        let (bytes, charge) = reader.read_frame(1)?.unwrap();
        assert_eq!(bytes.as_slice(), b"first");

        if cancel_owner { owner.cancel(); } else { execution.cancellation.cancel(); }
        assert!(!context.cancellation.is_cancelled());
        assert_eq!(reader.read_frame(1).err().unwrap(), cancelled());
        assert_eq!(reader.read_columns(0).err().unwrap(), cancelled());
        assert_eq!(memory.used_bytes(), charge.bytes());
        assert_eq!(context.spill_bytes(), 22);

        drop((reader, file));
        assert_eq!(context.spill_bytes(), 0);
        drop((bytes, charge));
        assert_eq!(memory.used_bytes(), 0);
    }
    Ok(())
}

impl ExpressionContext for QueryContext {
    fn session_env(&self) -> &rtdb_expr::SessionEnv { &self.session_env }
    fn statement_instant(&self) -> rtdb_expr::StatementInstant { self.statement_instant }
    fn current_time(&self) -> rtdb_value::instant_text::Instant { self.current_time }
    fn timezone(&self) -> &str { &self.timezone }
    fn entropy(&self) -> Option<&dyn rtdb_effects::Entropy> { self.entropy.as_deref() }
    fn monotonic(&self) -> Option<&dyn rtdb_effects::Monotonic> { self.monotonic.as_deref() }
    fn catalog(&self) -> Option<&dyn rtdb_expr::PgCatalogLookup> { Some(&self.catalog) }
    fn snapshot_token(&self) -> Option<&str> { self.snapshot_token() }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn owner_cancellation(&self) -> &CancellationToken { &self.owner_cancellation }
    fn observes_operators(&self) -> bool { crate::trace::operator_evidence_enabled(self) }
}

impl rtdb_query_columnar::BatchWork for Execution {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.context.check_cancelled() }
}

impl rtdb_query_operators::batch_join::JoinWork for QueryContext {
    fn join_build_rows(&self) -> i64 { self.options.join_build_rows }
    fn create_spill(&self) -> Result<rtdb_query_operators::spill::SpillWriter> { self.spill.create() }
    fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> { self.spill_reader(file) }
}
