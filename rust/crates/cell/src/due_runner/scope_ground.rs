//! What a node runs a database's scoped-erase jobs over (SHARD-v2 §5.1 R56): the two traits the shard writer's jobs read through
//! ([`rtdb_shard::PurgeReceipts`], [`rtdb_shard::RetainedScopes`]).
//!
//! - **The purge receipts** are read from the erase ledger and the erase's progress records, the settlement the adapter answers
//!   `Purged` by ([`rtdb_database::purge_landed`], R1), so a receipt that landed is the one a caller of `erase_status` is given.
//! - **The retained versions** of an anchor table are rewritten by K11's removal path.
//!
//! The rows a database wrote before its first `Place` are registered by home's scan at its first split, which runs in the shard
//! runtime ([`rtdb_shard::HomeFiles`]), not here.

use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_shard::{PurgeReceipts, RetainedScopes};
use rtdb_store::register::Db;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};

use crate::due::ScopeJobDue;

/// Where a node rewrites the retained versions of an anchor table, for the owner a scoped-erase job's due names (SHARD-v2 §5.1
/// R56).
pub trait ScopeGrounds: Send + Sync {
    /// The retained versions of the anchor table `due`'s owner holds, of the database `issuer`.
    fn retained(&self, issuer: Db, due: &ScopeJobDue) -> Arc<dyn RetainedScopes>;
}

/// The node's grounds (SHARD-v2 §5.1 R56): the anchor-table files of a retained version read and rewritten through the node's
/// store.
pub struct NodeScopeGrounds {
    units: UnitStore,
    memory: Arc<MemoryBudget>,
}

impl NodeScopeGrounds {
    pub fn new(units: UnitStore, memory: Arc<MemoryBudget>) -> Self { Self { units, memory } }
}

impl ScopeGrounds for NodeScopeGrounds {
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
