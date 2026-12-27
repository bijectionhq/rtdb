//! Pool head access supplied by the host to lifecycle operations.

use std::sync::Arc;
use rtdb_log::PoolLog;
use rtdb_store::register::Pool;
use rtdb_value::error::Result;

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
#[async_trait::async_trait]
pub trait PoolLogs: Send + Sync {
    async fn of(&self, pool: &Pool) -> Result<PoolLog>;
}

/// The pool logs and their optional resolver for parent roots.
pub struct LifecycleLogs<Roots> {
    pub pools: Arc<dyn PoolLogs>,
    pub parent_roots: Option<Arc<Roots>>,
}
