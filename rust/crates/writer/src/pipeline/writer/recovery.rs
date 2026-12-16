//! Settles interrupted appends and restores the writer from its fenced durable prefix.

use super::*;
use super::super::quarantine::WriterEquivocation;
use super::super::seat::{RecoveryCause, WriterMode};

/// A durable decision can reserve a slot beyond the last log frame.
fn resume_position(stream: FrameCoordinates, head: Lsn, through: Version) -> Result<(Version, Lsn)> {
    let decided = through.max(stream.version(head)?);
    let next_lsn = next(head)?.max(next(stream.own_lsn(decided)?)?);
    Ok((decided, next_lsn))
}

impl Writes<'_> {
    /// All claims after the acknowledged prefix have drained with definite refusals.
    /// Logkeeper breaks the capability on WallAhead, so renew it before sealing fresh frames.
    pub(super) async fn rewind_wall_ahead(&mut self, first: Version, decided_wall_us: Option<i64>, wall_us: i64) -> Result<()> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let observed_at = decided_wall_us.unwrap_or_else(|| self.database.options.wall.now().as_micros());
        seat.writer.observe_wall_ahead(observed_at, wall_us);
        let stream = self.database.state().stream;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        writer.pipeline.end_generation_and_withdraw_from(first.0);
        let (decided, next_lsn) = resume_position(stream, writer.acknowledged, Version(writer.pipeline.decided_through()))?;
        writer.sequencer.resume(decided);
        writer.next = next_lsn;
        match Box::pin(self.database.seat_lifecycle().roll()).await? {
            crate::Roll::InPlace(_) | crate::Roll::NotDue => Ok(()),
            crate::Roll::Fenced | crate::Roll::Lost => Err(no_writer()),
        }
    }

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
                let (decided, next_lsn) = resume_position(stream, writer.acknowledged, Version(writer.pipeline.decided_through())).ok()?;
                writer.sequencer.resume(decided);
                writer.next = next_lsn;
                Some(())
            });
            let mode = if resumed.is_some() {
                WriterMode::Serving
            } else if expired {
                WriterMode::Recovering(RecoveryCause::Expired)
            } else {
                WriterMode::Recovering(RecoveryCause::Other)
            };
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
        let Some(cause) = self.database.seat.phase.recovery_cause() else {
            return Ok(());
        };
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let writer_epoch = writer.writer_epoch;
        let acknowledged = writer.acknowledged;
        self.database.require_authority(writer_epoch)?;
        if let Some(seat) = self.database.db_log.seat().cloned() {
            let stand = seat.stand();
            if stand.unknown_seen() {
                let from = stand.segment.id;
                seat.writer.recover_append(&seat.log, from, writer_epoch.epoch.0).await.map_err(rtdb_log::write_error)?;
            } else if cause == RecoveryCause::Other && stand.fence_seen() {
                self.withdraw_writer();
                return Err(no_writer());
            } else if cause == RecoveryCause::Other && seat.writer.reseal_forced() {
                self.database.require_locally_clear()?;
                if !seat.writer.unfenced(seat.log.segments.as_ref()).await {
                    if seat.stand().fence_seen() {
                        self.withdraw_writer();
                        return Err(no_writer());
                    }
                    return Err(rtdb_log::log_error(logkeeper_contract::Refusal::Unreachable));
                }
                let from = stand.segment.id;
                let checkpoint = rtdb_fold_persisted::durable_roots::newest_checkpoint_in(
                    self.database.store.as_ref(), self.database.options.database, from,
                ).await?;
                match seat.writer.roll(from, checkpoint).await {
                    Ok(_) => {}
                    Err(logkeeper_contract::WriteError::Unknown(_)) if seat.stand().unknown_seen() => {
                        seat.writer.recover_append(&seat.log, from, writer_epoch.epoch.0).await.map_err(rtdb_log::write_error)?;
                    }
                    Err(_) if !seat.writer.holds().await => {
                        self.withdraw_writer();
                        return Err(no_writer());
                    }
                    Err(logkeeper_contract::WriteError::Definite(
                        logkeeper_contract::Refusal::HeadMoved { .. } | logkeeper_contract::Refusal::Fenced,
                    )) => {
                        self.withdraw_writer();
                        return Err(no_writer());
                    }
                    Err(error) => return Err(rtdb_log::write_error(error)),
                }
            }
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
        // catch_up already folded every frame. Reuse the same captured basis as a newly seated writer.
        let pipeline = self.database.write_view().new_pipeline()?;
        let (decided, next_lsn) = resume_position(stream, head, Version(pipeline.decided_through()))?;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        writer.pipeline = pipeline;
        writer.acknowledged = head;
        writer.sequencer.resume(decided);
        writer.next = next_lsn;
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

    #[tokio::test]
    async fn recovery_adopts_the_replayed_receipt_and_the_control_frame_beyond_it() {
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        db.apply_transaction(&put(3, 3, "acknowledged")).await.unwrap();
        let epoch = db.authority().unwrap();
        let request = put(1, 1, "landed");
        let planned = db.writes().decide_one(
            &request, TransactionOrder::Local, &VerifiedClaims::default(), None, None,
        ).await.unwrap();
        let Planned::Append(write) = planned else { panic!("expected a fresh decision") };
        let position = write.version;
        let window = std::time::Duration::from_secs(3600);
        let mut control = db.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let section = rtdb_fold_persisted::sections::HistoryWindow { micros: window.as_micros() as u64 };
        control.entry.sections = rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&section).unwrap().into_untyped(),
        ]).unwrap();
        let head = control.at;
        let version = control.version;
        let mut authority = db.write_view().append_authority(epoch.epoch).unwrap();
        assert!(authority.append(vec![write, control], 0).await.is_ok());
        assert!(db.state().head < head);
        let _ = db.writes().begin_write_recovery(AttemptError::Local(missing_receipt()));
        assert!(db.seat.phase.recovering());
        db.writes().recover_writer().await.unwrap();

        let writer = db.seat.phase.serving().unwrap();
        assert_eq!(writer.acknowledged, head);
        assert_eq!(writer.sequencer.last(), version);
        assert_eq!(writer.next, next(head).unwrap());
        assert_eq!(writer.pipeline.durable().head().applied_version(), version);
        assert_eq!(writer.pipeline.meta().history_window(), window);
        let replay = db.apply_transaction(&request).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), position.0);
        let after = db.apply_transaction(&put(2, 2, "after")).await.unwrap();
        assert_eq!(after.basis.position(), version.0 + 1);
    }
}
