use rtdb_types::{Anomaly, AnomalyCategory, Result, rtdb_v1::Basis};

use super::{FoldMeta, StoreFence};

impl FoldMeta {
    pub fn store_history_floor(&self) -> u64 {
        self.store.history_floor.unwrap_or(0)
    }

    pub fn require_store_history(&self, basis: Basis) -> Result<()> {
        if self.store.history_floor.is_some() {
            self.require_database_id(basis)?;
            if basis.position() < self.store_history_floor() {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
                    "The requested basis precedes the retained store history"));
            }
        }
        Ok(())
    }

    /// Check an exact dependency at the same index that orders byte-store writes.
    pub fn check_retained_store_basis(&self, basis: Basis) -> Result<()> {
        self.require_store_history(basis)?;
        self.require_applied(basis)
    }

    pub fn check_store_purge_basis(&self, since: Basis, keep_from: u64) -> Result<()> {
        if keep_from > since.position() {
            return Err(Anomaly::incorrect("rtdb.store/purge-floor-ahead", "A purge floor cannot exceed its basis"));
        }
        if self.has_custody_groups() || self.definitions.has_visibility_history() {
            return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
        }
        self.check_retained_store_basis(since)
    }

    pub fn check_store_purge_retention(&self) -> Result<()> {
        // Scoped holds use projected bases with a different version line.
        if !self.retention.scoped.is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "A scoped hold still retains history"));
        }
        Ok(())
    }
}

impl StoreFence {
    /// Raises the floor below which store history is no longer served; compaction drops the superseded versions.
    pub(super) fn raise_history_floor(&mut self, keep_from: u64) {
        if keep_from > self.history_floor.unwrap_or(0) {
            self.history_floor = Some(keep_from);
        }
    }
}
