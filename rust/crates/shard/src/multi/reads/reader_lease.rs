use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::Result};

use crate::{ReadLease, owner::reads::pinned::RetentionHold};
use super::ShardReader;

impl ShardReader {
    /// Takes the lease that holds `shards`' retention at `at` through this reader's port, for owners [`ShardReader::is_remote`]
    /// ([`ReadLease::take`]).
    pub async fn lease(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<ReadLease> {
        ReadLease::take(Arc::clone(&self.port), shards, at).await
    }

    pub(crate) async fn hold_retention(&self, shards: BTreeSet<ShardId>, at: Version) -> Result<Arc<dyn RetentionHold>> {
        Ok(Arc::new(self.lease(shards, at).await?))
    }
}
