//! What a node runs a database's scoped-erase jobs over (SHARD-v2 §5.1 R56): the three traits the shard writer's jobs read through
//! ([`rtdb_shard::BackfillGround`], [`rtdb_shard::PurgeReceipts`], [`rtdb_shard::RetainedScopes`]).
//!
//! The purge receipts are read from the erase ledger and the erase's progress records, the settlement the adapter answers `Purged`
//! by ([`rtdb_database::purge_landed`], R1), so a receipt that landed is the one a caller of `erase_status` is given. The files a
//! switch-over scan reads and the retained versions a compaction rewrites are the node's composition ([`ScopeGrounds`]).

use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_shard::{BackfillGround, PurgeReceipts, RetainedScopes};
use rtdb_store::register::Db;
use rtdb_value::error::Result;

use crate::due::ScopeJobDue;

/// Where a node reads the files its switch-over scans and rewrites the retained versions of an anchor table, for the owner a
/// scoped-erase job's due names (SHARD-v2 §5.1 R56).
pub trait ScopeGrounds: Send + Sync {
    /// The files `due`'s owner scans, of the database `issuer`.
    fn backfill(&self, issuer: Db, due: &ScopeJobDue) -> Arc<dyn BackfillGround>;

    /// The retained versions of the anchor table `due`'s owner holds, of the database `issuer`.
    fn retained(&self, issuer: Db, due: &ScopeJobDue) -> Arc<dyn RetainedScopes>;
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
