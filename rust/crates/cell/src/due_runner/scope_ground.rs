//! What a node runs a database's scoped-erase jobs over (SHARD-v2 §5.1 R56): the three traits the shard writer's jobs read through
//! ([`rtdb_shard::BackfillGround`], [`rtdb_shard::PurgeReceipts`], [`rtdb_shard::RetainedScopes`]).
//!
//! - **The switch-over scan's files** ([`CatalogBackfill`]): every live file the owner's head's catalog lists, which hold its
//!   history within retention, read row by row through the node's store ([`rtdb_maintenance::unit_backfill::scan_file`]), in one
//!   total order a restarted scan resumes in. The staged parts are not the ground's: the writer reads them from the owner's
//!   staging root. A file that carries no fingerprint set gets its sidecar where its catalog takes a derived publication from
//!   the database's writer: home's, through [`rtdb_fold_persisted::derived::DerivedPublisher`] once the job returned. A shard's
//!   own catalog takes none today; its files stay without a set, which K11's pass reads as a candidate for every unit (a superset).
//! - **Whether every owner scanned**: no other owner's scan due is still armed in the pool's due registers. A scan due is cleared
//!   only once its owner's scan covered every file and staged part ([`rtdb_shard::BackfillReport::complete`]); a scan with work
//!   left stays armed for its next fire.
//! - **The purge receipts** are read from the erase ledger and the erase's progress records, the settlement the adapter answers
//!   `Purged` by ([`rtdb_database::purge_landed`], R1), so a receipt that landed is the one a caller of `erase_status` is given.

use std::{collections::BTreeSet, sync::{Arc, Mutex}};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::catalog::{CatalogTrie, PublishRecord, unit_set_sidecar};
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard::{BackfillGround, FileScan, PurgeReceipts, RetainedScopes};
use rtdb_store::register::{Db, Pool};
use rtdb_tx::transact::HeadState;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    error::{Anomaly, Result},
    object::PhysicalObjectName,
};

use crate::due::{OwedScope, ScopeJobDue};
use crate::registers::Registers;

/// Where a node reads the files its switch-over scans and rewrites the retained versions of an anchor table, for the owner a
/// scoped-erase job's due names (SHARD-v2 §5.1 R56).
pub trait ScopeGrounds: Send + Sync {
    /// The files `due`'s owner scans, of the database `issuer`.
    fn backfill(&self, issuer: Db, due: &ScopeJobDue) -> Arc<dyn BackfillGround>;

    /// The retained versions of the anchor table `due`'s owner holds, of the database `issuer`.
    fn retained(&self, issuer: Db, due: &ScopeJobDue) -> Arc<dyn RetainedScopes>;
}

/// The node's grounds (SHARD-v2 §5.1 R56): the files of a scan read through the node's store, whether every owner scanned read
/// from the pool's due registers.
pub struct NodeScopeGrounds {
    units: UnitStore,
    memory: Arc<MemoryBudget>,
    registers: Registers,
    pool: Pool,
}

impl NodeScopeGrounds {
    pub fn new(units: UnitStore, memory: Arc<MemoryBudget>, registers: Registers, pool: Pool) -> Self { Self { units, memory, registers, pool } }
}

impl ScopeGrounds for NodeScopeGrounds {
    fn backfill(&self, issuer: Db, due: &ScopeJobDue) -> Arc<dyn BackfillGround> {
        Arc::new(CatalogBackfill {
            units: self.units.clone(), memory: Arc::clone(&self.memory), registers: self.registers.clone(), pool: self.pool.clone(),
            issuer, sidecars: due.shard() == Some(ShardId::HOME), held: Mutex::new(Vec::new()),
            producer: uuid::Uuid::new_v4(), sequence: Mutex::new(0),
        })
    }

    fn retained(&self, _issuer: Db, _due: &ScopeJobDue) -> Arc<dyn RetainedScopes> { Arc::new(RetainedNotInstalled) }
}

/// The retained versions of an anchor table before their rewrite through K11 is installed (SHARD-v2 §5.1 §2): anchors are still
/// encoded in root snapshots, which no rewrite reaches, so a compaction that has tombstones to carry into them waits, retryably,
/// and its due asks again. The live row compacts meanwhile.
struct RetainedNotInstalled;

#[async_trait]
impl RetainedScopes for RetainedNotInstalled {
    async fn compact_retained(&self, _tombstones: &std::collections::BTreeMap<[u8; 32], rtdb_fold_persisted::history::UnitAnchor>) -> Result<()> {
        Err(Anomaly::from_code(crate::errors::SCOPE_JOB_PENDING, "A scoped-erase job waits: the retained anchor table's rewrite is not installed"))
    }
}

/// The switch-over scan's files of one owner (SHARD-v2 §6 step 2): every live file of the owner's head's catalog, by table oid
/// and data object key, read through the node's store.
pub struct CatalogBackfill {
    units: UnitStore,
    memory: Arc<MemoryBudget>,
    registers: Registers,
    pool: Pool,
    issuer: Db,
    /// Whether the files' catalog takes a derived publication from the database's writer, so the scan builds their sidecars.
    sidecars: bool,
    held: Mutex<Vec<PublishRecord>>,
    /// The producer the sidecars' objects are named under, drawn for this scan, so a retried scan never reuses a name.
    producer: uuid::Uuid,
    sequence: Mutex<u64>,
}

/// The name the scan orders and resumes a file by: its table's oid, then its data object's key.
fn file_name(oid: u32, key: &str) -> String { format!("{oid:010}/{key}") }

impl CatalogBackfill {
    fn next_object(&self) -> PhysicalObjectName {
        let mut sequence = self.sequence.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let name = PhysicalObjectName { database_id: self.producer, sequence: *sequence };
        *sequence += 1;
        name
    }
}

/// One live file as the scan's order finds it.
struct Listed {
    name: String,
    table: rtdb_value::id::TableRef,
    oid: u32,
    descriptor: Arc<rtdb_fold_persisted::catalog::proto::publication::File>,
    object: rtdb_value::object::ObjectName,
}

#[async_trait]
impl BackfillGround for CatalogBackfill {
    async fn next(&self, head: &HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
        let catalog = head.catalog();
        let registry = catalog.table_catalog();
        // The least file after `after` in the scan's order: a restarted scan finds the same file again.
        let mut least: Option<Listed> = None;
        for table in catalog.tables() {
            let Some(entry) = registry.entry(table) else { continue };
            let tries = catalog.tries(table).await?;
            for (meta, descriptor) in tries.files().iter().zip(tries.descriptors()) {
                let key = CatalogTrie::published(descriptor)?.data_key(&entry.slug)?;
                let name = file_name(entry.oid, key.as_str());
                if after.is_some_and(|after| name.as_str() <= after) || least.as_ref().is_some_and(|least| least.name <= name) {
                    continue;
                }
                least = Some(Listed { name, table: table.clone(), oid: entry.oid, descriptor: Arc::clone(descriptor), object: meta.object.name });
            }
        }
        let Some(listed) = least else { return Ok(None) };
        let trie = CatalogTrie::published(&listed.descriptor)?;
        let entry = registry.entry(&listed.table)
            .ok_or_else(|| Anomaly::from_code(crate::errors::DUE_EXECUTOR, "A table the catalog lists has no registry entry"))?;
        let placed = !head.snapshot().placement(&listed.table).is_home();
        let read = rtdb_maintenance::unit_backfill::scan_file(&self.units, &trie.data_key(&entry.slug)?, trie.data_object().as_ref(), placed, &self.memory).await?;
        let sidecar = if self.sidecars && trie.unit_set_object().is_none() {
            unit_set_sidecar(&self.units, listed.oid, catalog.at(), listed.object, self.next_object(), &read.units).await?
        } else {
            None
        };
        Ok(Some(FileScan { name: listed.name, attaches: read.attaches, sidecar }))
    }

    async fn publish_sidecar(&self, record: PublishRecord) -> Result<()> {
        self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(record);
        Ok(())
    }

    fn take_sidecars(&self) -> Vec<PublishRecord> {
        std::mem::take(&mut *self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    async fn every_shard_scanned(&self) -> Result<bool> {
        let owed = self.registers.timers().scope_jobs_of(&self.pool, self.issuer).await?;
        Ok(!owed.iter().any(|due| due.job == OwedScope::Backfill && due.shard().is_some_and(|shard| shard != ShardId::HOME)))
    }
}

/// The purge receipts of one database's erases, read from its erase ledger and progress records alone (SHARD-v2 §2, R1).
pub(crate) struct LedgerReceipts {
    site: rtdb_writer::EraseSite,
}

impl LedgerReceipts {
    pub(crate) fn over(site: rtdb_writer::EraseSite) -> Self { Self { site } }
}

#[async_trait]
impl PurgeReceipts for LedgerReceipts {
    async fn purged(&self, positions: &BTreeSet<u64>) -> Result<BTreeSet<u64>> {
        let mut landed = BTreeSet::new();
        for position in positions {
            if rtdb_database::purge_landed(&self.site, *position).await? {
                landed.insert(*position);
            }
        }
        Ok(landed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SHARD-v2 §6 step 2 (R56): the scan orders files by table oid, then by data object key, so a resumed scan's `after` finds
    /// the next file in one total order.
    #[test]
    fn files_order_by_table_then_object_key() {
        assert!(file_name(1, "b") < file_name(2, "a"), "a lower table's files come first");
        assert!(file_name(7, "a") < file_name(7, "b"));
        assert!(file_name(9, "z") < file_name(10, "a"), "oids are zero-padded, so their order is numeric");
    }

    /// SHARD-v2 §6 step 3 (R56): home's scan waits while another owner's scan due is armed, and not on its own or another job's.
    /// Guessed fixture: in-memory registers and an empty store.
    #[tokio::test]
    async fn every_owner_scanned_once_no_other_owner_s_scan_due_is_armed() {
        let registers = Registers::in_memory();
        let pool = Pool::new("p");
        let issuer = Db(uuid::Uuid::from_bytes([3; 16]));
        let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), "node");
        let grounds = NodeScopeGrounds::new(
            rtdb_unit_store::memory::units(), MemoryBudget::new(1 << 20), registers.clone(), pool.clone(),
        );
        let home = ScopeJobDue::backfill(ShardId::HOME, 1, issuer.0);
        let two = ScopeJobDue::backfill(ShardId(2), 1, uuid::Uuid::from_bytes([4; 16]));
        let ground = grounds.backfill(issuer, &home);
        assert!(ground.every_shard_scanned().await.unwrap(), "no scan is owed");
        use rtdb_writer::due::DueReporter as _;
        reporter.arm_scope_job(issuer.0, home, 0).await.unwrap();
        reporter.arm_scope_job(issuer.0, ScopeJobDue::freeze_clear(ShardId(2), 1, issuer.0), 0).await.unwrap();
        assert!(ground.every_shard_scanned().await.unwrap(), "home's own scan and another job owe no other owner's scan");
        reporter.arm_scope_job(issuer.0, two, 0).await.unwrap();
        assert!(!ground.every_shard_scanned().await.unwrap(), "shard 2's scan is still owed");
        let marker = crate::due_queue::DueMarker::scope_job(pool.clone(), 0, issuer, &two);
        registers.timers().clear(&marker).await.unwrap();
        assert!(ground.every_shard_scanned().await.unwrap(), "shard 2's scan ran to its end");
    }
}
