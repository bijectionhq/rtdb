//! What one statement captured (Pass J, 3.1). A [`CommittedCapture`] has its default database by construction, beside any
//! other captured databases. An [`OverlaidCapture`] is one database, read with a writer suffix or a transaction's own writes.

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_fold_persisted::read::{DatabaseCapture, Read};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod capture_step;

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

    pub fn single(database: impl rtdb_value::error::Wording, capture: DatabaseCapture) -> Self {
        Self {
            default_database: database.worded(),
            default: capture,
            others: BTreeMap::new(),
        }
    }

    pub fn default_database(&self) -> &str {
        &self.default_database
    }

    pub fn database(&self, name: &str) -> Result<&DatabaseCapture> {
        capture_step::chosen(name == self.default_database, &self.default, self.others.get(name))
            .ok_or_else(|| Anomaly::from_code(rtdb_plan::errors::UNKNOWN_DB, format!("Unknown database: {name}")))
    }

    pub fn databases(&self) -> impl Iterator<Item = (&str, &DatabaseCapture)> {
        std::iter::once((self.default_database.as_str(), &self.default))
            .chain(self.others.iter().map(|(name, capture)| (name.as_str(), capture)))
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

/// Exactly one database read with a writer suffix or a transaction's own writes: one [`DatabaseCapture`], whose
/// durable cut remains the base of its private read.
#[derive(Clone)]
pub struct OverlaidCapture {
    database: String,
    capture: DatabaseCapture,
}

impl OverlaidCapture {
    pub fn new(database: impl rtdb_value::error::Wording, capture: DatabaseCapture) -> Self {
        Self { database: database.worded(), capture }
    }

    /// Single-partition overlaid capture, as index-time transaction resolution reads at one shard.
    pub fn single(database: impl Into<String>, read: Read, storage: Arc<BufferPool>) -> Result<Self> {
        Ok(Self::new(database.into(), DatabaseCapture::from_read(read, storage)?))
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn capture(&self) -> &DatabaseCapture {
        &self.capture
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::SpaceId;
    use rtdb_fold_persisted::HeadState;
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_fold_persisted::catalog::PageCache;

    fn sample_read() -> (Read, Arc<BufferPool>) {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let storage = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([3; 16]),
            &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            Default::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let cut = head.cut();
        (rtdb_fold_persisted::read::read(&head, None, cut).unwrap(), storage)
    }

    #[test]
    fn a_committed_capture_has_its_default_database_and_an_overlaid_one_reads_at_the_same_cut() {
        let (read, storage) = sample_read();
        let db = DatabaseCapture::from_read(read.clone(), Arc::clone(&storage)).unwrap();
        let committed = CommittedCapture::single("xtdb", db);
        assert_eq!(committed.default_database(), "xtdb");
        assert_eq!(committed.database("xtdb").unwrap().cut(), read.cut());
        assert!(committed.database("missing").is_err());

        let overlaid = OverlaidCapture::single("xtdb", read, storage).unwrap();
        assert_eq!(overlaid.database(), "xtdb");
        let empty = overlaid.capture();
        assert_eq!(empty.cut(), committed.database("xtdb").unwrap().cut());
        assert_eq!(empty.cap(), None);
        assert_eq!(empty.basis().cut(), None);
    }
}
