//! Simulation only. The caller schedules each interruption and reattaches
//! through the normal host lifecycle over retained media.
use rtdb_value::error::Result;
use super::{Attachment, HostHandle};

impl HostHandle {
    /// Inspect a retained decision before resending the original adapter submission.
    pub async fn simulated_receipt(
        &self, db: &Attachment, principal: &rtdb_auth::Principal, retry: &rtdb_value::retry_identity::RetryIdentity,
        fingerprint: [u8; 32],
    ) -> Result<Option<rtdb_tx::transact::Receipt>> {
        let result = self.simulated_seats(db)?.simulated_receipt(
            db.serving_scope(), principal.receipt_namespace().into_bytes(), retry, fingerprint,
        ).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Flush and register the writer's retained root. Returns its LSN and digest.
    pub async fn simulated_persist(&self, db: &Attachment) -> Result<(u64, [u8; 32])> {
        let result = self.simulated_seats(db)?.simulated_persist(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Submit the companion instant series once. Returns the two positions and system times.
    pub async fn simulated_instants(&self, db: &Attachment, id: &[u8]) -> Result<[(u64, i64); 2]> {
        let result = self.simulated_seats(db)?.simulated_instants(db.serving_scope(), id).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Replace the start at 20 with an equal value and add 50 above the restore cap.
    pub async fn simulated_correction(&self, db: &Attachment, id: &[u8]) -> Result<(u64, i64)> {
        let result = self.simulated_seats(db)?.simulated_correction(db.serving_scope(), id).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Read the complete companion page as (signed start, committed origin).
    pub async fn simulated_instant_rows(&self, db: &Attachment, id: &[u8]) -> Result<Vec<(i64, u64)>> {
        let result = self.simulated_seats(db)?.simulated_instant_rows(db.serving_scope(), id).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Raise the exact history floor and run local jobs. Observe actual packing separately.
    pub async fn simulated_pack_through(&self, db: &Attachment, requested: u64) -> Result<(u64, [u8; 32])> {
        let result = self.simulated_seats(db)?.simulated_pack_through(db.serving_scope(), requested).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Applied version, packed_history blocks and slots, then a separate witness fence read.
    pub async fn simulated_physical(&self, db: &Attachment) -> Result<(u64, usize, usize, u64)> {
        let result = self.simulated_seats(db)?.simulated_physical(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Return the cap and source root of the in-place restore.
    pub async fn simulated_restore(&self, db: &Attachment, micros: i64) -> Result<(i64, u64, [u8; 32])> {
        let result = self.simulated_seats(db)?.simulated_restore(db.serving_scope(), micros).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Lose all ephemeral answers and read back the fence. This does not erase database rows.
    pub async fn simulated_purge_answers(&self, db: &Attachment) -> Result<u64> {
        let result = self.simulated_seats(db)?.simulated_purge_answers(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }
}
