//! Stored archive handle for a database's sealed frame and birth history, below `floor_evidence`,
//! `head_evidence`, and `seal_history`.

use std::sync::Arc;

use rtdb_fold_persisted::history::evidence::archived_birth;
use rtdb_log::{DatabaseLog, sealed_frame::SealedBirth};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_unit_store::unit_store::UnitStore;

pub struct StoredSealHistory {
    pub(crate) store: Arc<UnitStore>,
    pub(crate) domain: String,
}

impl StoredSealHistory {
    pub fn new(store: Arc<UnitStore>, domain: String) -> Self {
        Self { store, domain }
    }

    /// The unit store the history and the lineage manifests are read from.
    pub fn store(&self) -> &UnitStore { &self.store }

    pub fn archive(&self, log: &DatabaseLog) -> Archive<'_> {
        Archive::new(self.store.as_ref(), &self.domain, log.database(), log.verifier.now().replication())
    }

    pub async fn kept_any_birth(&self, log: &DatabaseLog) -> rtdb_value::error::Result<Option<SealedBirth>> {
        archived_birth(&self.archive(log), |born| born.same_database(&log.db)).await
    }
}
