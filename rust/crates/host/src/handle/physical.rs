//! Simulation only. The caller schedules each interruption and reattaches
//! through the normal host lifecycle over retained media.
use rtdb_value::error::{Anomaly, Result};
use super::{Attachment, HostHandle, HostNodeParts, not_served};

impl HostHandle {
    fn simulated_seats(&self, attachment: &Attachment) -> Result<&rtdb_cell::lifecycle::seats::Seats> {
        match &self.node {
            Some(HostNodeParts::ReadWrite(node)) if matches!(self.lifecycle.current(), crate::driver::HostStatus::Serving(_)) =>
                Ok(node.agent.seats().as_ref()),
            _ => Err(not_served(attachment.name(), "the host is not a serving writer node")),
        }
    }

    /// Samples the active segment and applied physical LSN. A later append can race the sample.
    pub async fn simulated_writer(&self, attachment: &Attachment) -> Result<(logkeeper_contract::SegmentRef, logkeeper_contract::Lsn)> {
        let result = self.simulated_seats(attachment)?.simulated_writer(attachment.serving_scope()).await?;
        self.simulated_seats(attachment)?;
        Ok(result)
    }

    /// The parts in which the state that this node serves differs from a replay of its own log. None is the only right answer.
    pub async fn simulated_replay_differences(&self, attachment: &Attachment) -> Result<Vec<String>> {
        let result = self.simulated_seats(attachment)?.simulated_replay_differences(attachment.serving_scope()).await?;
        self.simulated_seats(attachment)?;
        Ok(result)
    }

    /// Reads the original seal and inclusion proof at a logical receipt position.
    /// A pending seal supplies no evidence of absence.
    pub async fn simulated_frame(
        &self, attachment: &Attachment, position: u64,
    ) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        let result = self.simulated_seats(attachment)?.simulated_frame(attachment.serving_scope(), position).await?;
        self.simulated_seats(attachment)?;
        Ok(result)
    }

    /// Return once the writer has paused, before releasing the two clients.
    pub async fn simulated_pair(&self, db: &Attachment)
        -> Result<tokio::sync::oneshot::Receiver<rtdb_writer::writer::PairArrival>>
    {
        let arrival = self.simulated_seats(db)?.simulated_pair(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(arrival)
    }

    pub async fn simulated_opened_checkpoint(&self, db: &Attachment) -> Result<Option<(u64, [u8; 32])>> {
        let root = self.simulated_seats(db)?.simulated_opened_checkpoint(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(root)
    }

    pub fn simulated_live_registration(&self, db: &Attachment) -> Result<Option<logkeeper_contract::SegmentId>> {
        Ok(self.simulated_seats(db)?.simulated_live_registration(db.serving_scope()))
    }

    /// Lose one actual cursor write acknowledgement after first polls.
    pub fn simulated_lost_cursor(
        &self, db: &Attachment, targets: &[logkeeper_contract::SegmentId],
    ) -> Result<tokio::sync::oneshot::Receiver<logkeeper_contract::SegmentId>> {
        let database = db.serving_scope().r#ref.database_id.0;
        self.simulated_seats(db)?.pool_log().scoped_heads()
            .ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Unreachable))?
            .simulate_lost_cursor(database, targets).map_err(rtdb_log::log_error)
    }

    /// Suspend a real selected page on this node only, before polling its first follow.
    pub fn simulated_retirement_cut(
        &self, db: &Attachment, target: logkeeper_contract::SegmentId,
    ) -> Result<tokio::sync::oneshot::Receiver<(Vec<logkeeper_contract::SegmentId>, tokio::sync::oneshot::Receiver<()>)>> {
        let database = db.serving_scope().r#ref.database_id.0;
        self.simulated_seats(db)?.pool_log().scoped_heads()
            .ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::Unreachable))?
            .simulate_retirement_cut(database, target).map_err(rtdb_log::log_error)
    }

    /// Fill one follow budget plus a final candidate in both insertion and name order.
    /// No method accepts a caller-selected key for deletion.
    pub async fn simulated_interrupt_registrations(
        &self, db: &Attachment, media: &crate::memory::MemoryMedia,
    ) -> Result<(Vec<logkeeper_contract::SegmentId>, crate::memory::SimulatedKeyReader)> {
        let scope = db.serving_scope();
        let seats = self.simulated_seats(db)?;
        let (active, _) = seats.simulated_writer(scope).await?;
        let log = seats.pool_log().database(scope.r#ref.database_id.0);
        let version = log.head().await.map_err(rtdb_log::log_error)?.version;
        let ids = media.create_orphans(active.log_ref(), version).await?;
        let Some(&first) = ids.first() else {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::KEY_HOME, "The media made no orphan key"));
        };
        let reader = media.lease_orphan(active.log_ref(), first).await?;
        for &id in &ids {
            media.block_secondary(active.log_ref().log, id);
            seats.simulated_interrupt_registration(scope, id).await?;
        }
        self.simulated_seats(db)?;
        Ok((ids, reader))
    }

    pub async fn simulated_lease_reader(
        &self, db: &Attachment,
    ) -> Result<(rtdb_log::Witnessed, impl Fn(rtdb_log::Witnessed) -> bool + use<>)> {
        let reader = self.simulated_seats(db)?.simulated_lease_reader(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(reader)
    }

    /// For each supplied name, observe regional state and journal membership,
    /// plus the database’s retained unbounded lease deadline, if present.
    pub async fn simulated_leases(
        &self, db: &Attachment, ids: &[logkeeper_contract::SegmentId],
    ) -> Result<(Vec<(rtdb_log::SegmentKeyState, bool)>, Option<rtdb_log::WitnessedDeadline>)> {
        let result = self.simulated_seats(db)?.simulated_leases(db.serving_scope(), ids).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Inspect a retained decision before resending the original adapter submission.
    pub async fn simulated_receipt(
        &self, db: &Attachment, principal: &rtdb_auth::Principal, retry: &rtdb_domain::retry_identity::RetryIdentity,
        fingerprint: [u8; 32],
    ) -> Result<Option<rtdb_tx_contract::receipt::Receipt>> {
        let result = self.simulated_seats(db)?.simulated_receipt(
            db.serving_scope(), principal.receipt_namespace().into_bytes(), retry, fingerprint,
        ).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Observe the latest covered root after losing the writer's confirmation.
    pub async fn simulated_unanswered_checkpoint(&self, db: &Attachment) -> Result<(u64, [u8; 32])> {
        let result = self.simulated_seats(db)?.simulated_unanswered_checkpoint(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Flush and register the writer's retained root. Returns its LSN and digest.
    pub async fn simulated_persist(&self, db: &Attachment) -> Result<(u64, [u8; 32])> {
        let result = self.simulated_seats(db)?.simulated_persist(db.serving_scope()).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Return the sender inputs and exact writer replies in submission order.
    pub async fn simulated_instants(
        &self, db: &Attachment, id: &[u8],
    ) -> Result<[(rtdb_typed_model::submit::Submit, rtdb_tx_contract::receipt::Receipt, rtdb_log::sealed_frame::SealedFrame); 2]> {
        let result = self.simulated_seats(db)?.simulated_instants(db.serving_scope(), id).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Reopen the companion sender's Home slot without submitting another edit.
    pub async fn simulated_instant_receipt(
        &self, db: &Attachment, retry: &rtdb_domain::retry_identity::RetryIdentity, fingerprint: [u8; 32],
    ) -> Result<Option<rtdb_tx_contract::receipt::Receipt>> {
        let result = self.simulated_seats(db)?.simulated_receipt(
            db.serving_scope(), [14; 32], retry, fingerprint,
        ).await?;
        self.simulated_seats(db)?;
        Ok(result)
    }

    /// Return the correction stamp and the pre-correction page granted after it applied.
    pub async fn simulated_correction(&self, db: &Attachment, id: &[u8]) -> Result<((u64, i64), Vec<(i64, u64)>)> {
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

    /// Return the retained root and both granted pages in acquisition order.
    pub async fn simulated_pack_through(
        &self, db: &Attachment, requested: u64, id: &[u8],
    ) -> Result<((u64, [u8; 32]), [Vec<(i64, u64)>; 2])> {
        let result = self.simulated_seats(db)?.simulated_pack_through(db.serving_scope(), requested, id).await?;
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
