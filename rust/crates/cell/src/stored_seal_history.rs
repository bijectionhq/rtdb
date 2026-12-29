//! Stored archive handle for a database's committed packets, below `floor_evidence`, `head_evidence`, and `seal_history`.

use std::sync::Arc;

use rtdb_cell_registers::pool_logs::ScopedLog;
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_store::register::Db;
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

    /// The packets kept of `db`. `log` proves each one that is read.
    pub fn archive<'a>(&'a self, log: &'a ScopedLog, db: Db) -> Archive<'a> {
        Archive::new(self.store.as_ref(), &self.domain, db.0, log.log.as_ref())
    }
}
