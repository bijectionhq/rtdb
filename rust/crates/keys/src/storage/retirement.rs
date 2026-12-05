use async_trait::async_trait;
use rtdb_types::kernel::Settled;

use rtdb_types::store::{ObjectKey, Result};
use crate::storage::ledger::Ledger;

pub type DeletionObserver = Box<dyn FnOnce(Settled) + Send>;

#[async_trait]
pub trait Retirement: Send + Sync {
    fn ledger(&self) -> rtdb_types::Result<Ledger>;
    async fn delete_versions(&self, key: &ObjectKey, observer: DeletionObserver) -> Result<Settled>;
}
