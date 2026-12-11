//! What a node runs a database's scoped-erase jobs over (SHARD-v2 §5.1 R56): the purge receipts the shard writer's jobs read
//! through ([`rtdb_shard::PurgeReceipts`]), read from the erase ledger and the erase's progress records, the settlement the adapter
//! answers `Purged` by ([`rtdb_database::purge_landed`], R1), so a receipt that landed is the one a caller of `erase_status` is
//! given.
//!
//! The anchor table a root names is written by the shard runtime's own flush from the compacted live rows (SHARD-v2 §5.1 §2), so
//! the node supplies no ground for it. The rows a database wrote before its first `Place` are registered by home's scan at its
//! first split, which runs in the shard runtime ([`rtdb_shard::HomeFiles`]), not here.

use std::collections::BTreeSet;

use async_trait::async_trait;
use rtdb_shard::PurgeReceipts;
use rtdb_value::error::Result;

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
