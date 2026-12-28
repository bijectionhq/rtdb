//! The deployment supplies Logkeeper's cluster bootstrap and renewable credentials.
//! The pool directory never opens a bucket or issues transport requests.
use std::{collections::BTreeMap, sync::Arc};

use rtdb_cell_custody::pools::Directory;
use rtdb_domain::placement::Scope;
use rtdb_log::{ClusterConnection, RtdbLog, SourceId, StorageRefusal};
use rtdb_pool_feed::KeeperRoster;
use rtdb_value::error::Result;

pub struct PoolConnection {
    pub cluster: ClusterConnection,
    pub sources: Vec<SourceId>,
}

pub struct HostedLogs {
    pub pools: BTreeMap<Scope, PoolConnection>,
    pub max_skew_us: u64,
    pub pool_keks: Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks>,
}

impl HostedLogs {
    fn pool(&self, scope: &Scope) -> Result<&PoolConnection> {
        self.pools.get(scope).ok_or_else(|| StorageRefusal::Unauthorized.anomaly())
    }
}

#[async_trait::async_trait]
impl Directory for HostedLogs {
    async fn connect(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>> {
        let client = self.pool(scope)?.cluster.connect(scope, self.max_skew_us).await
            .map_err(StorageRefusal::anomaly)?;
        Ok(Arc::new(client))
    }

    async fn sources(&self, scope: &Scope) -> Result<KeeperRoster> {
        // A configured roster supplies hints. Only a sweep proves coverage.
        Ok(KeeperRoster { keepers: self.pool(scope)?.sources.clone(), complete: false })
    }
}
