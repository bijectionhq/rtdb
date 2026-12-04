use std::sync::Arc;

use rtdb_reclaim::{Grant, DatabaseId, erase::CondemnedKey};
use rtdb_types::{Anomaly, kernel::KeyName};

use crate::{Error, ObjectKey, ObjectStore, Result};

use super::{
    Settled,
    ledger::{CommittedGrant, ReclamationLedger, refusal},
    trace::observe_delete,
};

/// Performs physical reclamation in one database storage.
pub struct ReclamationDeleter {
    database: DatabaseId,
    objects: Arc<dyn ObjectStore>,
}

/// A checked grant for one provider call in its database storage.
pub struct GrantedDeletion {
    key: ObjectKey,
    grant: Grant,
}

/// The provider has confirmed deletion or conclusive absence for this exact grant.
#[derive(Debug)]
pub struct ConfirmedDeletion {
    grant: Grant,
    outcome: Settled,
}

impl ConfirmedDeletion {
    pub(in crate::reclaim) fn grant(&self) -> &Grant {
        &self.grant
    }

    pub fn outcome(&self) -> Settled {
        self.outcome
    }
}

impl GrantedDeletion {
    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Records a provider confirmation while the worker still owns this operation.
    pub fn confirm(self, outcome: Settled) -> ConfirmedDeletion {
        observe_delete(&self.grant, outcome);
        ConfirmedDeletion {
            grant: self.grant,
            outcome,
        }
    }
}

/// Destroys a committed key grant using the configured service for this ledger's storage.
/// The writer supplies this grant after applying its history mirror.
pub async fn destroy_key_grant(
    ledger: &ReclamationLedger,
    grant: &CommittedGrant,
    destroy: impl AsyncFnOnce(&CondemnedKey) -> rtdb_types::Result<KeyName>,
) -> rtdb_types::Result<ConfirmedDeletion> {
    let snapshot = ledger.read().await?;
    let authority =
        CondemnedKey::from_committed(snapshot.state(), grant.grant().clone()).map_err(refusal)?;
    let expected = KeyName { domain: authority.domain(), generation: authority.generation() };
    if destroy(&authority).await? != expected {
        return Err(Anomaly::fault(
            "rtdb.storage/key-destruction-generation",
            "The key provider confirmed a different generation",
        ));
    }
    let outcome = Settled::Deleted;
    observe_delete(grant.grant(), outcome);
    Ok(ConfirmedDeletion {
        grant: grant.grant().clone(),
        outcome,
    })
}

impl ReclamationDeleter {
    /// The caller pairs the ledger and object store of the same storage.
    pub fn new(ledger: &ReclamationLedger, objects: Arc<dyn ObjectStore>) -> Self {
        Self {
            database: ledger.database(),
            objects,
        }
    }

    /// Executes the provider effect after the caller reads back the grant's history mirror.
    /// The caller commits the returned outcome to the ledger.
    pub async fn delete_grant(&self, grant: &CommittedGrant) -> Result<ConfirmedDeletion> {
        if self.database != grant.grant().database() {
            return Err(Error::Closed(
                "The grant belongs to another database id".into(),
            ));
        }
        super::of(self.objects.as_ref())
            .delete_granted(GrantedDeletion {
                key: grant.object_key()?,
                grant: grant.grant().clone(),
            })
            .await
    }
}
