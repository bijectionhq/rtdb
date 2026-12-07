use std::sync::Arc;

use {crate::{Grant, erase::clip::CondemnedKey}, rtdb_budget::kernel::DatabaseId};
use {rtdb_value::error::Anomaly, rtdb_budget::kernel::KeyName};

use rtdb_blob::{error::{Error, Result}};
use rtdb_store::{DeleteOutcome};
use rtdb_unit_store::retirement::Retirement;

use super::{CommittedGrant, ReclamationLedger, authenticated::refused as refusal, trace::observe_delete};

/// Performs physical reclamation in one database storage.
pub struct ReclamationDeleter {
    database: DatabaseId,
    retirement: Arc<dyn Retirement>,
}

/// The provider has confirmed deletion or conclusive absence for this exact grant.
#[derive(Debug)]
pub struct ConfirmedDeletion {
    grant: Grant,
    outcome: DeleteOutcome,
}

impl ConfirmedDeletion {
    pub(in crate::ledger) fn grant(&self) -> &Grant {
        &self.grant
    }

    pub fn outcome(&self) -> DeleteOutcome {
        self.outcome
    }
}

/// Destroys a committed key grant using the configured service for this ledger's storage.
/// The writer supplies this grant after applying its history mirror.
pub async fn destroy_key_grant(
    ledger: &ReclamationLedger,
    grant: &CommittedGrant,
    destroy: impl AsyncFnOnce(&CondemnedKey) -> rtdb_value::error::Result<KeyName>,
) -> rtdb_value::error::Result<ConfirmedDeletion> {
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
    let outcome = DeleteOutcome::Deleted;
    observe_delete(grant.grant(), outcome);
    Ok(ConfirmedDeletion {
        grant: grant.grant().clone(),
        outcome,
    })
}

impl ReclamationDeleter {
    /// The caller pairs the ledger and retirement authority of the same storage.
    pub fn new(ledger: &ReclamationLedger, retirement: Arc<dyn Retirement>) -> Self {
        Self {
            database: ledger.database(),
            retirement,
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
        let key = grant.object_key()?;
        let grant = grant.grant().clone();
        let observed = grant.clone();
        let outcome = self.retirement
            .delete_versions(&key, Box::new(move |outcome| observe_delete(&observed, outcome)))
            .await?;
        Ok(ConfirmedDeletion { grant, outcome })
    }
}
