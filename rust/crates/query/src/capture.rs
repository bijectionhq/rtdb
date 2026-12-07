//! Statement read capture (Pass J §3.1): one immutable [`ReadCapture`] per statement.
//!
//! - [`ReadCapture::Committed`] holds a [`CommittedCapture`] whose default database is present by construction,
//!   alongside any other captured databases.
//! - [`ReadCapture::Overlaid`] holds an [`OverlaidCapture`] of exactly one database with `NonEmpty<Partition>`
//!   built through the read law with a writer suffix or a transaction's own writes.
//! - Both variants carry one [`ReaderScope`] and one statement [`ReadLease`], whose own deadline is the effective
//!   deadline (cross-pass X13).

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_fold_core::temporal::basis::Basis as TemporalBasis;
use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_fold_persisted::read::{
    DatabaseCapture, NonEmpty, Partition, Read, basis_for_window, partition_share::PartitionShare,
    temporal_basis_for_read,
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_query_scan::ReaderScope;
pub use rtdb_unit_store::ReadLease;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::TimedCut as Cut,
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

/// Committed per-database captures with the default database present by construction.
///
/// Snapshot tokens are issued only from `&CommittedCapture`, making tokens over overlaid reads unrepresentable.
#[derive(Clone)]
pub struct CommittedCapture {
    default_database: String,
    default: DatabaseCapture,
    others: BTreeMap<String, DatabaseCapture>,
}

impl CommittedCapture {
    pub fn new(
        default_database: impl Into<String>,
        default: DatabaseCapture,
        mut others: BTreeMap<String, DatabaseCapture>,
    ) -> Self {
        let default_database = default_database.into();
        others.remove(&default_database);
        Self { default_database, default, others }
    }

    pub fn single(database: impl Into<String>, capture: DatabaseCapture) -> Self {
        Self {
            default_database: database.into(),
            default: capture,
            others: BTreeMap::new(),
        }
    }

    pub fn default_database(&self) -> &str {
        &self.default_database
    }

    pub fn default_capture(&self) -> &DatabaseCapture {
        &self.default
    }

    pub fn database(&self, name: &str) -> Result<&DatabaseCapture> {
        if name == self.default_database {
            return Ok(&self.default);
        }
        self.others
            .get(name)
            .ok_or_else(|| Anomaly::incorrect("xtdb/unknown-db", format!("Unknown database: {name}")))
    }

    pub fn databases(&self) -> impl Iterator<Item = (&str, &DatabaseCapture)> {
        std::iter::once((self.default_database.as_str(), &self.default))
            .chain(self.others.iter().map(|(name, capture)| (name.as_str(), capture)))
    }

    pub fn database_names(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.default_database.as_str())
            .chain(self.others.keys().map(String::as_str))
    }

    pub fn with_system_time_cap(self, cap: Option<Timestamp>) -> Result<Self> {
        let default = self.default.with_system_time_cap(cap)?;
        let others = self
            .others
            .into_iter()
            .map(|(name, capture)| Ok((name, capture.with_system_time_cap(cap)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(Self {
            default_database: self.default_database,
            default,
            others,
        })
    }
}

/// Exactly one database read with a writer suffix or a transaction's own writes (`NonEmpty<Partition>`).
#[derive(Clone)]
pub struct OverlaidCapture {
    database: String,
    cut: Cut,
    basis: TemporalBasis,
    cap: Option<Timestamp>,
    partitions: NonEmpty<Partition>,
    storage: Arc<BufferPool>,
}

impl OverlaidCapture {
    pub fn new(
        database: impl Into<String>,
        cut: Cut,
        basis: TemporalBasis,
        cap: Option<Timestamp>,
        partitions: NonEmpty<Partition>,
        storage: Arc<BufferPool>,
    ) -> Self {
        Self {
            database: database.into(),
            cut,
            basis,
            cap,
            partitions,
            storage,
        }
    }

    /// Single-partition overlaid capture, as used by index-time transaction resolution.
    pub fn single(database: impl Into<String>, read: Read, storage: Arc<BufferPool>) -> Result<Self> {
        let cut = read.cut();
        let basis = temporal_basis_for_read(&read)?;
        let cap = read.snapshot().system_time_cap();
        Ok(Self {
            database: database.into(),
            cut,
            basis,
            cap,
            partitions: NonEmpty::single(Partition::whole(read)),
            storage,
        })
    }

    /// Cross-shard overlaid capture, as used by a read-write session transaction spanning shards.
    pub fn sharded(
        database: impl Into<String>,
        cut: Cut,
        basis: TemporalBasis,
        cap: Option<Timestamp>,
        placement: &ShardPlacement,
        reads: Vec<(ShardId, Read)>,
        storage: Arc<BufferPool>,
    ) -> Result<Self> {
        let parts: Vec<Partition> = reads
            .into_iter()
            .flat_map(|(shard, read)| {
                PartitionShare::shares_of(shard, placement)
                    .into_iter()
                    .map(move |share| Partition::new(read.clone(), share))
            })
            .collect();
        let partitions = NonEmpty::try_from_vec(parts).ok_or_else(|| {
            Anomaly::fault("rtdb.shard/no-part", "An overlaid capture holds no partition")
        })?;
        Ok(Self {
            database: database.into(),
            cut,
            basis,
            cap,
            partitions,
            storage,
        })
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn cut(&self) -> Cut {
        self.cut
    }

    pub fn basis(&self) -> TemporalBasis {
        self.basis
    }

    pub fn cap(&self) -> Option<Timestamp> {
        self.cap
    }

    pub fn partitions(&self) -> &NonEmpty<Partition> {
        &self.partitions
    }

    pub fn storage(&self) -> &Arc<BufferPool> {
        &self.storage
    }

    pub fn system_limit(&self, extra_cap: Option<Timestamp>) -> Option<Timestamp> {
        let cap = match (self.cap, extra_cap) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.basis.cut().map(|cut| cap.map_or(cut, |cap| cap.min(cut)))
    }

    pub fn for_window(&self, exclusive_cap: Timestamp) -> Result<TemporalBasis> {
        basis_for_window(self.basis, exclusive_cap)
    }
}

/// Everything one statement may read: its database captures, one [`ReaderScope`], and one statement [`ReadLease`].
#[derive(Clone)]
pub enum ReadCapture {
    Committed {
        capture: CommittedCapture,
        scope: ReaderScope,
        lease: Option<Arc<ReadLease>>,
    },
    Overlaid {
        capture: OverlaidCapture,
        scope: ReaderScope,
        lease: Option<Arc<ReadLease>>,
    },
}

impl ReadCapture {
    pub fn committed(
        capture: CommittedCapture,
        scope: ReaderScope,
        lease: Option<Arc<ReadLease>>,
    ) -> Self {
        Self::Committed { capture, scope, lease }
    }

    pub fn overlaid(
        capture: OverlaidCapture,
        scope: ReaderScope,
        lease: Option<Arc<ReadLease>>,
    ) -> Self {
        Self::Overlaid { capture, scope, lease }
    }

    pub fn as_committed(&self) -> Option<&CommittedCapture> {
        match self {
            Self::Committed { capture, .. } => Some(capture),
            Self::Overlaid { .. } => None,
        }
    }

    pub fn as_overlaid(&self) -> Option<&OverlaidCapture> {
        match self {
            Self::Overlaid { capture, .. } => Some(capture),
            Self::Committed { .. } => None,
        }
    }

    pub fn is_overlaid(&self) -> bool {
        matches!(self, Self::Overlaid { .. })
    }

    pub fn scope(&self) -> &ReaderScope {
        match self {
            Self::Committed { scope, .. } | Self::Overlaid { scope, .. } => scope,
        }
    }

    pub fn lease(&self) -> Option<&Arc<ReadLease>> {
        match self {
            Self::Committed { lease, .. } | Self::Overlaid { lease, .. } => lease.as_ref(),
        }
    }

    pub fn default_database(&self) -> &str {
        match self {
            Self::Committed { capture, .. } => capture.default_database(),
            Self::Overlaid { capture, .. } => capture.database(),
        }
    }

    pub fn database_names(&self) -> Vec<&str> {
        match self {
            Self::Committed { capture, .. } => capture.database_names().collect(),
            Self::Overlaid { capture, .. } => vec![capture.database()],
        }
    }

    pub fn partitions(&self, database: &str) -> Result<&NonEmpty<Partition>> {
        match self {
            Self::Committed { capture, .. } => Ok(capture.database(database)?.partitions()),
            Self::Overlaid { capture, .. } if capture.database() == database => Ok(capture.partitions()),
            Self::Overlaid { .. } => Err(Anomaly::incorrect("xtdb/unknown-db", format!("Unknown database: {database}"))),
        }
    }

    pub fn storage(&self, database: &str) -> Result<&Arc<BufferPool>> {
        match self {
            Self::Committed { capture, .. } => Ok(capture.database(database)?.storage()),
            Self::Overlaid { capture, .. } if capture.database() == database => Ok(capture.storage()),
            Self::Overlaid { .. } => Err(Anomaly::incorrect("xtdb/unknown-db", format!("Unknown database: {database}"))),
        }
    }

    pub fn cut(&self, database: &str) -> Result<Cut> {
        match self {
            Self::Committed { capture, .. } => Ok(capture.database(database)?.cut()),
            Self::Overlaid { capture, .. } if capture.database() == database => Ok(capture.cut()),
            Self::Overlaid { .. } => Err(Anomaly::incorrect("xtdb/unknown-db", format!("Unknown database: {database}"))),
        }
    }

    pub fn basis(&self, database: &str) -> Result<TemporalBasis> {
        match self {
            Self::Committed { capture, .. } => Ok(capture.database(database)?.basis()),
            Self::Overlaid { capture, .. } if capture.database() == database => Ok(capture.basis()),
            Self::Overlaid { .. } => Err(Anomaly::incorrect("xtdb/unknown-db", format!("Unknown database: {database}"))),
        }
    }

    pub fn with_reader_scope(mut self, next: ReaderScope) -> Self {
        match &mut self {
            Self::Committed { scope, .. } | Self::Overlaid { scope, .. } => *scope = next,
        }
        self
    }

    pub fn with_lease(mut self, next: Arc<ReadLease>) -> Self {
        match &mut self {
            Self::Committed { lease, .. } | Self::Overlaid { lease, .. } => *lease = Some(next),
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::kernel::DatabaseId;
    use rtdb_fold_persisted::HeadState;
    use rtdb_fold_persisted::meta::FoldMeta;
    use rtdb_fold_persisted::catalog::PageCache;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::ObjectStore;

    fn sample_read() -> (Read, Arc<BufferPool>) {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let storage = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([3; 16]),
            &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            Default::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let cut = head.cut();
        (rtdb_fold_persisted::read::read(&head, None, cut).unwrap(), storage)
    }

    #[test]
    fn committed_and_overlaid_captures_enforce_default_database_and_single_db_overlay() {
        let (read, storage) = sample_read();
        let db = DatabaseCapture::from_read(read.clone(), Arc::clone(&storage)).unwrap();
        let committed = ReadCapture::committed(
            CommittedCapture::single("xtdb", db),
            ReaderScope::Unrestricted,
            None,
        );
        assert!(!committed.is_overlaid());
        assert!(committed.as_committed().is_some());
        assert_eq!(committed.default_database(), "xtdb");
        assert_eq!(committed.partitions("xtdb").unwrap().len(), 1);
        assert!(committed.partitions("missing").is_err());

        let overlaid = ReadCapture::overlaid(
            OverlaidCapture::single("xtdb", read, storage).unwrap(),
            ReaderScope::Unrestricted,
            None,
        );
        assert!(overlaid.is_overlaid());
        assert!(overlaid.as_committed().is_none());
        assert!(overlaid.as_overlaid().is_some());
        assert_eq!(overlaid.database_names(), vec!["xtdb"]);
        assert!(overlaid.partitions("other").is_err());
    }
}
