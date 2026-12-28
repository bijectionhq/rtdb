//! An authenticated log for one pool. The directory owns placement.
use std::sync::Arc;

use rtdb_domain::placement::Scope;
use rtdb_log::RtdbLog;
use rtdb_store::register::Pool;
use rtdb_value::error::Result;

#[derive(Clone)]
pub struct ScopedLog {
    pub scope: Scope,
    pub log: Arc<dyn RtdbLog>,
}

#[async_trait::async_trait]
pub trait PoolLogs: Send + Sync {
    async fn of(&self, pool: &Pool) -> Result<ScopedLog>;
}

pub struct LifecycleLogs<Roots> {
    pub pools: Arc<dyn PoolLogs>,
    pub parent_roots: Option<Arc<Roots>>,
}
