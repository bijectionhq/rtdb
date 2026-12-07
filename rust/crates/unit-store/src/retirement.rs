use async_trait::async_trait;

use rtdb_blob::{key::ObjectKey, error::Result};
use rtdb_store::{DeleteOutcome};
use crate::ledger::Ledger;

pub type DeletionObserver = Box<dyn FnOnce(DeleteOutcome) + Send>;

#[async_trait]
pub trait Retirement: Send + Sync {
    fn ledger(&self) -> rtdb_value::error::Result<Ledger>;
    async fn delete_versions(&self, key: &ObjectKey, observer: DeletionObserver) -> Result<DeleteOutcome>;
}
