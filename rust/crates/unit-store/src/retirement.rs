use async_trait::async_trait;

use rtdb_store::{DeleteOutcome, key::ObjectKey, error::Result};
use crate::ledger::Ledger;

pub type DeletionObserver = Box<dyn FnOnce(DeleteOutcome) + Send>;

#[async_trait]
pub trait Retirement: Send + Sync {
    fn ledger(&self) -> rtdb_value::error::Result<Ledger>;
    async fn delete_versions(&self, key: &ObjectKey, observer: DeletionObserver) -> Result<DeleteOutcome>;
}
