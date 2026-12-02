use std::sync::Arc;

use rtdb_reclaim::{Grant, Incarnation};

use crate::{Error, ObjectKey, ObjectStore, Result};

use super::{
    Settled,
    ledger::{CommittedGrant, ReclamationLedger},
    trace::observe_delete,
};

/// Performs physical reclamation in one database residence.
pub struct ReclamationDeleter {
    database: Incarnation,
    objects: Arc<dyn ObjectStore>,
}

/// A checked grant for one provider call in its database residence.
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

impl ReclamationDeleter {
    /// The caller pairs the ledger and object store of the same residence.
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
                "The grant belongs to another database incarnation".into(),
            ));
        }
        self.objects
            .delete_granted(GrantedDeletion {
                key: grant.object_key()?,
                grant: grant.grant().clone(),
            })
            .await
    }
}
