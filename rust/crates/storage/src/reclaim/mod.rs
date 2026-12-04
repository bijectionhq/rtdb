pub mod allocate;
pub mod deletion;
pub mod erase;
mod image;
pub mod ledger;
pub mod names;
pub mod pages;
pub mod roots;
mod trace;

pub use rtdb_reclaim::{self as kernel, Settled};

use std::sync::Arc;

use async_trait::async_trait;

use crate::{Error, ObjectKey, ObjectStore, Result, sealing::cipher::Cipher};
use deletion::{ConfirmedDeletion, GrantedDeletion};
use kernel::DatabaseId;
use ledger::ReclamationLedger;

/// A store's part in physical reclamation: its ledger, its granted deletions and its local settlement of unreachable
/// objects. A store hands it out from [`ObjectStore::reclamation`]; one without it reclaims nothing.
#[async_trait]
pub trait Reclamation: Send + Sync {
    /// Constructs a handle for this store's physical reclamation ledger.
    /// The caller supplies the authoritative database id and stable ledger cipher.
    /// Reads authenticate existing revisions. Initialization binds an empty ledger to that pair.
    fn open_ledger(&self, _database: DatabaseId, _cipher: Arc<Cipher>) -> rtdb_types::Result<ReclamationLedger> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.storage/reclaim-ledger", "The storage does not provide a reclamation ledger"))
    }
    /// Deletes the granted address and reports the confirmed provider outcome.
    async fn delete_granted(&self, _deletion: GrantedDeletion) -> Result<ConfirmedDeletion> {
        Err(no_provider())
    }
    /// Reclaims an unreachable immutable object in storage with local settlement.
    /// A false result leaves the collector's obligation pending.
    async fn reclaim_unreachable_object(&self, _key: &ObjectKey) -> Result<bool> {
        Ok(false)
    }
}

struct NoReclamation;

impl Reclamation for NoReclamation {}

/// The reclamation `store` hands out, or one that reclaims nothing.
pub fn of(store: &dyn ObjectStore) -> &dyn Reclamation {
    store.reclamation().unwrap_or(&NoReclamation)
}

fn no_provider() -> Error {
    Error::Closed("The store has no reclamation provider".into())
}
