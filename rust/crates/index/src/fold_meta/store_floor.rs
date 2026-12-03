use rtdb_types::{Anomaly, AnomalyCategory, Result, rtdb_v1::Basis};

use super::FoldMeta;

impl FoldMeta {
    pub fn store_history_floor(&self) -> u64 {
        self.store_history_floor.unwrap_or(0)
    }

    pub fn require_store_history(&self, basis: Basis) -> Result<()> {
        if self.store_history_floor.is_some() {
            self.require_incarnation(basis)?;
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

    /// Raises the floor below which store history is no longer served; compaction drops the superseded versions.
    pub fn reclaim_store_history(&self, keep_from: u64) -> Self {
        let mut next = self.clone();
        if keep_from > self.store_history_floor() {
            next.store_history_floor = Some(keep_from);
        }
        next
    }

    pub fn check_store_purge_retention(&self) -> Result<()> {
        // Scoped holds use projected bases with a different version line.
        if !self.scoped_holds.is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "A scoped hold still retains history"));
        }
        Ok(())
    }
}
