use async_trait::async_trait;
use rtdb_budget::kernel::Settled;

use rtdb_store::{key::ObjectKey, error::Result};
use crate::ledger::Ledger;

pub type DeletionObserver = Box<dyn FnOnce(Settled) + Send>;

#[async_trait]
pub trait Retirement: Send + Sync {
    fn ledger(&self) -> rtdb_value::error::Result<Ledger>;
    async fn delete_versions(&self, key: &ObjectKey, observer: DeletionObserver) -> Result<Settled>;
}
