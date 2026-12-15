//! Settles interrupted appends and restores the writer from its fenced durable prefix.

use super::*;
use super::super::quarantine::WriterEquivocation;
use super::super::seat::WriterMode;

/// A durable decision can reserve a slot beyond the last log frame.
fn resume_position(stream: FrameCoordinates, head: Lsn, through: Version) -> Result<(Version, Lsn)> {
    let decided = through.max(stream.version(head)?);
    let next_lsn = next(head)?.max(next(stream.own_lsn(decided)?)?);
    Ok((decided, next_lsn))
}

impl Writes<'_> {
    pub(super) async fn append_failed(&mut self, error: AttemptError) -> Anomaly {
        if let AttemptError::SegmentLog(SegmentLogError::Equivocated { held, sent }) = error {
            let incident = WriterEquivocation { database: self.database.options.database, held, sent };
            let error = incident.raise(self.database.options.incidents.as_ref());
            self.database.quarantine_writer(held, sent).await;
            return error;
        }
        self.begin_write_recovery(error)
    }

    pub(in crate::pipeline) fn begin_write_recovery(&mut self, error: AttemptError) -> Anomaly {
        let unsent = matches!(error, AttemptError::BeforeAppend(_));
        // Logkeeper's contract: "Expired: nothing of this batch was appended; retry on a new segment at the same
        // position."
        let definite = unsent || matches!(error, AttemptError::SegmentLog(
            SegmentLogError::Expired | SegmentLogError::PastEnd { .. } | SegmentLogError::Ended { split: true, .. }
                | SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::NotInScope | SegmentLogError::StorageDenied { .. }
        ));
        let expired = matches!(error, AttemptError::SegmentLog(SegmentLogError::Expired));
        let anomaly = match error {
            AttemptError::SegmentLog(
                error @ (SegmentLogError::Fenced | SegmentLogError::Unauthorized | SegmentLogError::NotInScope | SegmentLogError::StorageDenied { .. } | SegmentLogError::Ended { .. }),
            ) => self.mutation_failed(error),
            AttemptError::SegmentLog(error) => super::super::segment_log_error(error),
            AttemptError::Local(error) | AttemptError::BeforeAppend(error) => error,
        };
        if definite && anomaly.is(&Kind::Conflict(ConflictKind::Quarantined)) {
            self.withdraw_writer();
            return anomaly;
        }
        let pressure = anomaly.is(&Kind::Busy(BusyKind::FlushPressure));
        if pressure || self.database.db_log.quota_bytes().is_some() && anomaly.is(&Kind::Busy(BusyKind::LogFull)) {
            self.note_flush_pressure();
        }
        let local_expired_reset = expired
            && self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen())
            && self.database.seat.phase.prefix().is_some();
        let stream = self.database.seat.phase.prefix().and_then(|state| {
            let local_unsent_reset = unsent
                && self.database.db_log.seat().is_some_and(|seat| {
                    let stand = seat.stand();
                    !stand.fence_seen() && !stand.unknown_seen()
                })
                && self.database.seat.phase.serving().is_some_and(|writer| {
                    writer.acknowledged == state.head && writer.writer_epoch.epoch >= state.epoch
                });
            (local_expired_reset || local_unsent_reset).then_some(state.stream)
        });
        if let Some(writer) = self.database.seat.phase.writer_mut() {
            tracing::debug!(database = %self.database.options.database, epoch = ?writer.writer_epoch.epoch,
                refusal = %anomaly.code.name, "Recovering the log writer after an interrupted write");
            writer.pipeline.withdraw();
            let resumed = stream.and_then(|stream| {
                writer.pipeline.resume().ok()?;
                let (decided, next_lsn) = resume_position(stream, writer.acknowledged, Version(writer.pipeline.decided_through())).ok()?;
                writer.sequencer.resume(decided);
                writer.next = next_lsn;
                Some(())
            });
            let mode = if resumed.is_some() { WriterMode::Serving } else { WriterMode::Recovering };
            self.database.seat.phase.set_mode(mode);
        }
        if pressure || definite { anomaly } else { interrupted(anomaly) }
    }

    /// Recovers a writer that a failed write left recovering. The failed write keeps its own error. A recovery that
    /// does not finish leaves the writer recovering, or withdraws it, so the next write retries it.
    pub(in crate::pipeline) async fn recover_after_failure(&mut self) {
        if let Err(error) = self.recover_writer().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code,
                message = error.message.as_deref().unwrap_or(""), "Writer recovery after a failed write did not finish");
        }
    }

    /// Recovers a writer that a failed write left recovering, then appends the boundary cut its seat's segment owes when
    /// the recovery sealed the writer onward onto a fresh segment.
    pub(in crate::pipeline) async fn recover_writer(&mut self) -> Result<()> {
        if !self.database.seat.phase.recovering() {
            return Ok(());
        }
        self.recover_prefix().await?;
        Box::pin(self.database.flush_writer().cut_owed_boundary()).await
    }

    async fn recover_prefix(&mut self) -> Result<()> {
        Box::pin(async move {
        if !self.database.seat.phase.recovering() {
            return Ok(());
        }
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let writer_epoch = writer.writer_epoch;
        let acknowledged = writer.acknowledged;
        self.database.require_authority(writer_epoch)?;
        if let Some(seat) = self.database.db_log.seat()
            && seat.stand().unknown_seen()
        {
            let from = seat.stand().segment.id;
            seat.writer.recover_append(&seat.log, from, writer_epoch.epoch.0).await.map_err(rtdb_log::write_error)?;
        }
        // A recovering writer reads the head under its own writer epoch: a fenced or ended log refuses it.
        let Some(head) = self.database.db_log.fresh_head().await.and_then(|head| head.held_at(writer_epoch.epoch)).map_err(super::super::segment_log_error)? else {
            self.withdraw_writer();
            return Err(no_writer());
        };
        self.database.catch_up(head).await?;
        self.database.require_authority(writer_epoch)?;
        if let Some(seat) = self.database.db_log.seat() {
            row_deadlines::settle(&seat.log).await?;
            self.database.upgrade_reaction_debt(&seat.log, writer_epoch).await?;
            self.database.arm_recovered_reaction_conversions(&seat.log).await?;
        }
        self.database.open_automatic_expiry().await?;
        self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        self.database.write_view().keep_full_evidence_packs(writer_epoch, head).await?;
        if head < acknowledged {
            // The writer acknowledged commits the log no longer holds.
            self.withdraw_writer();
            return Err(rtdb_log::segment_log::log_head_regressed(head, acknowledged));
        }
        let state = self.database.seat.phase.prefix().ok_or_else(no_writer)?;
        if state.epoch > writer_epoch.epoch || acknowledged.0.saturating_add(1) < state.floor.0 {
            self.withdraw_writer();
            return Err(no_writer());
        }
        if let Some(gate) = self.database.seat.phase.writer().and_then(|writer| writer.hold_gate.as_ref()) {
            gate.settle_recovered(head).await?;
        }
        let stream = state.stream;
        let reload = state.records.iter().zip(&state.entry_sections).enumerate().any(|(offset, (record, sections))| {
            state.floor.0 + offset as u64 > acknowledged.0
                && (matches!(record, Record::Extension(_)) || reload_writer_fold(sections))
        });
        if reload {
            let pipeline = self.database.write_view().new_pipeline()?;
            let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
            writer.pipeline = pipeline;
            writer.next = next(head)?;
            writer.sequencer.resume(stream.version(head)?);
            writer.acknowledged = head;
            self.database.seat.phase.set_mode(WriterMode::Serving);
            return Ok(());
        }
        let buffers = Arc::clone(&self.database.buffers);
        let record_facts = self.database.db_log.record_facts();
        let (state, writer) = self.database.seat.phase.writing_mut().ok_or_else(no_writer)?;
        for (offset, record) in state.records.iter().enumerate() {
            let position = state.floor.0 + offset as u64;
            if position <= acknowledged.0 {
                continue;
            }
            let logical = stream.version(Lsn(position))?.0;
            let sections = &state.entry_sections[offset];
            if let Some(EntryBatch::Application(tx)) = EntryBatch::read(sections, record_facts)? {
                let record = TransactionRecord::Tx(tx);
                writer.pipeline.recover_decoded(&buffers, logical, record).await?;
            } else {
                for anchor in control_anchors(record, sections, logical) {
                    anchor.apply(&mut writer.pipeline)?;
                }
            }
            writer.acknowledged = Lsn(position);
        }
        if let Some(lo) = state.transactions.head().meta.witnessed_lo() {
            writer.pipeline.fold_control(|meta| Ok(meta.witnessed(lo)))?;
        }
        writer.pipeline.resume()?;
        let (decided, next_lsn) = resume_position(stream, head, Version(writer.pipeline.decided_through()))?;
        writer.sequencer.resume(decided);
        writer.next = next_lsn;
        if writer.pipeline.durable().cut() == state.transactions.cut() {
            writer.pipeline.durable_mut().rebase(state.transactions.head().clone())?;
        }
        self.database.seat.phase.set_mode(WriterMode::Serving);
        Ok(())
        }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_follows_both_the_log_and_decisions_in_the_aligned_stream() {
        let stream = FrameCoordinates::aligned(20);
        assert_eq!(resume_position(stream, Lsn(7), Version(25)).unwrap(), (Version(27), Lsn(8)));
        assert_eq!(resume_position(stream, Lsn(7), Version(29)).unwrap(), (Version(29), Lsn(10)));
        assert!(resume_position(stream, Lsn(u64::MAX), Version(29)).is_err());
        assert!(resume_position(FrameCoordinates::default(), Lsn(7), Version(u64::MAX)).is_err());
    }
}
