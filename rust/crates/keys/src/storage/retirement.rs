use async_trait::async_trait;
use rtdb_types::kernel::Settled;

use rtdb_types::store::{Error, ObjectKey, Result};
use crate::storage::{ObjectStore, ledger::Ledger};

pub type DeletionObserver = Box<dyn FnOnce(Settled) + Send>;

#[async_trait]
pub trait Retirement: Send + Sync {
    fn ledger(&self) -> rtdb_types::Result<Ledger> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.storage/reclaim-ledger", "The storage does not provide a reclamation ledger"))
    }

    async fn delete_versions(&self, _key: &ObjectKey, _observer: DeletionObserver) -> Result<Settled> {
        Err(Error::Closed("The store has no reclamation provider".into()))
    }

    async fn reclaim_unreachable_object(&self, _key: &ObjectKey) -> Result<bool> {
        Ok(false)
    }
}

struct NoRetirement;

impl Retirement for NoRetirement {}

pub fn of(store: &dyn ObjectStore) -> &dyn Retirement {
    store.retirement().unwrap_or(&NoRetirement)
}
