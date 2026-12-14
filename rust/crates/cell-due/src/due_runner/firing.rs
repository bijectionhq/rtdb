//! Orders each fired invitation under its renewing claim through settlement.

use super::*;
use crate::due_queue::SegmentDuePayload;

impl DueRunner {
    /// Fires one due purpose, implementing:
    /// - Amendment 7 row deadlines (deferred while suspended, destination-only after move)
    /// - Bounded wake concurrency for wake-requiring purposes.
    pub async fn fire_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        match purpose {
            DuePurpose::RowDeadline(row) => {
                row_deadlines::require_home_target(row.target)?;
                // Amendment 7: deferred (never dropped!) while Suspended; destination-only after move.
                match self.executor.head_state(db).await? {
                    HeadFireState::Suspended => Ok(FireOutcome::Deferred),
                    HeadFireState::EndMoved | HeadFireState::EndDropped | HeadFireState::OtherEnd => {
                        Ok(FireOutcome::Superseded)
                    }
                    HeadFireState::Hot | HeadFireState::Cold => {
                        let _permit = self.wake_permits.acquire().await.expect("semaphore open");
                        self.executor.fire_row_deadline(db, row).await?;
                        Ok(FireOutcome::Done)
                    }
                }
            }
            other => {
                let _permit = if !other.is_pool_level() {
                    Some(self.wake_permits.acquire().await.expect("semaphore open"))
                } else {
                    None
                };
                self.executor.run_purpose(db, other).await
            }
        }
    }

    /// Pure T34 state transition for one item's attempt failure: exponential backoff up to
    /// `max_attempts`, then `Escalated{since_micros, last_error, attempts}` refiring at the
    /// required non-zero `escalation_ceiling`.
    pub fn record_failure(
        &self,
        current: Option<&DueItemState>,
        now_micros: i64,
        error: String,
    ) -> (DueItemState, Duration) {
        let attempts = match current {
            Some(DueItemState::Backing { attempts, .. }) => attempts.saturating_add(1),
            Some(DueItemState::Escalated { attempts, .. }) => attempts.saturating_add(1),
            _ => 1,
        };
        if attempts >= self.config.max_attempts {
            let since_micros = match current {
                Some(DueItemState::Escalated { since_micros, .. }) => *since_micros,
                _ => now_micros,
            };
            let state = DueItemState::Escalated { since_micros, last_error: error, attempts };
            (state, self.config.escalation_ceiling)
        } else {
            let delay = self.retry_delay(attempts);
            let next_at_micros = now_micros.saturating_add(delay.as_micros() as i64);
            let state = DueItemState::Backing { attempts, next_at_micros, last_error: error };
            (state, delay)
        }
    }

    /// The wait before attempt `attempts + 1` of a failing item: exponential from the initial backoff, and the required
    /// non-zero escalation ceiling once the item has escalated (T34).
    fn retry_delay(&self, attempts: u32) -> Duration {
        if attempts >= self.config.max_attempts {
            return self.config.escalation_ceiling;
        }
        let shift = attempts.saturating_sub(1).min(16);
        self.config.initial_backoff.saturating_mul(1u32 << shift).min(self.config.escalation_ceiling)
    }

    /// Runs `act` under the claim `held` to its end, renewing the claim every quarter of the escalation ceiling to one
    /// ceiling ahead ([`Attempt::Renew`]), and answers the act's outcome with the claim's last successor. A claim's
    /// successor comes due only after a ceiling without renewal, so a live act is never cut short and no other runner
    /// fires the item while it runs, even under wall-clock skew of up to three quarters of the ceiling.
    ///
    /// `None` when a renewal finds the claim retired (the item was cleared or disposed while the act ran), or when
    /// renewals keep failing until half the claim is left: the act is then stopped, because the item is no longer this
    /// runner's to act on.
    async fn run_claimed(
        &self, act: impl std::future::Future<Output = Result<FireOutcome>>, mut held: DueWork,
    ) -> Option<(FireOutcome, DueWork)> {
        let timers = self.registers.timers();
        let ceiling = self.config.escalation_ceiling;
        tokio::pin!(act);
        loop {
            tokio::select! {
                biased;
                result = &mut act => {
                    let outcome = match result {
                        Ok(outcome) => outcome,
                        Err(error) if [rtdb_log::errors::MOVING, rtdb_log::errors::RESUMING].contains(&error.code) => FireOutcome::Deferred,
                        Err(error) => FireOutcome::Failed {
                            error: format!("{}: {}", error.code, error.message.as_deref().unwrap_or_default()),
                        },
                    };
                    return Some((outcome, held));
                }
                () = self.monotonic.sleep(ceiling / 4) => {
                    let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                    match timers.retime(&held, now.saturating_add(millis(ceiling)), Attempt::Renew).await {
                        Ok(Some(renewed)) => held = renewed.work,
                        Ok(None) => {
                            tracing::warn!(key = %held.marker.key(), "A due item's claim was retired while its act ran; the act stops");
                            return None;
                        }
                        Err(error) if held.marker.at.saturating_sub(now) <= millis(ceiling / 2) => {
                            tracing::warn!(key = %held.marker.key(), code = %error.code.name, "A due item's claim could not be renewed; the act stops");
                            return None;
                        }
                        Err(error) => tracing::debug!(key = %held.marker.key(), code = %error.code.name, "A due item's claim renewal failed"),
                    }
                }
            }
        }
    }

    /// Fires one invitation under a claim (audit 7 S8). The claim is a [`DueRegisters::retime`] of the invitation's
    /// generation to one escalation ceiling ahead: only the runner whose CAS retires that generation acts, so neither an
    /// old and a new shard owner nor two tenures of one node fire it twice, and its successor stays queued, so a runner
    /// that stops or dies mid-fire never loses it. While the act runs the runner renews its claim every quarter of the
    /// ceiling ([`Self::run_claimed`]), so the successor never comes due while the act runs and the act is never cut
    /// short. The act's outcome then settles the successor, re-times it for the item's next occurrence, or backs it off
    /// toward the escalation ceiling (T34).
    ///
    /// [`DueRegisters::retime`]: crate::due_queue::DueRegisters::retime
    pub(crate) async fn fire_work(&self, work: &DueWork, split: bool) -> Result<()> {
        let timers = self.registers.timers();
        match work.marker.kind {
            DueKind::RowDeadline => {
                if let Some(payload) = timers.current_marker_name(work).await? {
                    row_payload(&work.marker, &payload)?;
                }
            }
            DueKind::AfterErase => {
                if let Some(payload) = timers.current_marker_name(work).await? {
                    after_erase_payload(&work.marker, &payload)?;
                }
            }
            _ => {}
        }
        if split && timers.relocate(work).await? {
            return Ok(());
        }
        if !timers.current(work).await? {
            return Ok(());
        }
        let ceiling = self.config.escalation_ceiling;
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if self.holds_due_for_move(&work.marker).await? {
            timers.retime(work, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;
            return Ok(());
        }
        let Some(claim) = timers.retime(work, now.saturating_add(millis(ceiling)), Attempt::Claim { by: &self.node }).await? else {
            return Ok(());
        };
        let Some((outcome, held)) = self.run_claimed(self.fire_marker(&work.marker, &claim.work.marker), claim.work.clone()).await
        else {
            return Ok(());
        };
        let claim = crate::due_queue::Retimed { work: held, failures: claim.failures };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let outcome = if self.holds_due_for_move(&work.marker).await? { FireOutcome::NotYet } else { outcome };
        match outcome {
            FireOutcome::Done | FireOutcome::Superseded => timers.settle(&claim.work, now).await?,
            FireOutcome::Later { at } => {
                timers.retime_fire(&claim.work, now, at.max(now), Attempt::Succeeded).await?;
            }
            FireOutcome::NotYet | FireOutcome::Deferred => {
                timers.retime_fire(&claim.work, now, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;
            }
            FireOutcome::Rerouted => {
                timers.retime_fire(&claim.work, now, now.saturating_add(millis(BUCKET_REVIEW_EVERY)), Attempt::Wait).await?;
            }
            FireOutcome::Failed { error } => {
                let attempts = u32::from(claim.failures) + 1;
                let delay = self.retry_delay(attempts);
                if let Some(retried) = timers.retime_fire(&claim.work, now, now.saturating_add(millis(delay)), Attempt::Retry).await? {
                    self.failures.record(work.marker.kind, retried.failures);
                }
                if attempts >= self.config.max_attempts {
                    tracing::warn!(key = %work.marker.key(), attempts, error = %error, "A due item escalated");
                } else {
                    tracing::debug!(key = %work.marker.key(), attempts, error = %error, "A due item backs off");
                }
            }
        }
        Ok(())
    }

    /// Fires what `marker` names as its due purpose (Pass C §3.3).
    ///
    /// `claimed` is the successor the fire's claim indexed. The claim's CAS removed `marker`'s own entry from its subject
    /// index and carried the entry's body (payload, segment subject, deadline) onto `claimed`, so every body read goes
    /// through `claimed`, and register disposal names `claimed`, the invitation that is armed while the fire runs.
    async fn fire_marker(&self, marker: &DueMarker, claimed: &DueMarker) -> Result<FireOutcome> {
        if self.holds_due_for_move(marker).await? {
            return Ok(FireOutcome::NotYet);
        }
        let timers = self.registers.timers();
        let at_micros = marker.at.saturating_mul(1_000);
        let malformed = |what: &str| malformed(marker, what);
        let db = || marker.db().ok_or_else(|| malformed("database"));
        let purpose = match marker.kind {
            DueKind::RegisterDisposal => {
                return Ok(match self.executor.dispose_registers(claimed).await? {
                    Disposal::Disposed => FireOutcome::Done,
                    Disposal::NotOwner => FireOutcome::Rerouted,
                });
            }
            DueKind::RowDeadline => {
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded) };
                let (db, row) = row_payload(marker, &payload)?;
                return self.fire_purpose(db, &DuePurpose::RowDeadline(row)).await;
            }
            DueKind::Orphan | DueKind::Fence => {
                let subject = timers.marker_segment(claimed).await?.ok_or_else(|| malformed("segment subject"))?;
                let segment_id = u128::from_str_radix(marker.subject(), 16).map_err(|_| malformed("segment"))?;
                let db = subject.db;
                let segment = serde_json::to_vec(&SegmentDuePayload { segment_id, subject })
                    .map_err(|_| malformed("encodable segment"))?;
                let purpose = if marker.kind == DueKind::Orphan {
                    DuePurpose::Orphan { segment, at_micros }
                } else {
                    DuePurpose::Fence { segment, at_micros }
                };
                return self.fire_purpose(db, &purpose).await;
            }
            DueKind::ForkEdge => {
                let parent = timers.marker_name(claimed).await?
                    .and_then(|name| Uuid::try_parse(&name).ok())
                    .ok_or_else(|| malformed("fork parent"))?;
                DuePurpose::ForkEdge { parent, at_micros }
            }
            DueKind::ForkStaging => {
                let attempt = timers.marker_name(claimed).await?.ok_or_else(|| malformed("staging attempt"))?;
                DuePurpose::ForkStaging { attempt, at_micros }
            }
            DueKind::Fork => DuePurpose::Fork { at_micros: timers.marker_deadline(claimed).await?.saturating_mul(1_000) },
            DueKind::Unbound => DuePurpose::Unbound { at_micros },
            DueKind::Awake => DuePurpose::Awake { at_micros },
            DueKind::Dispose => DuePurpose::Dispose { at_micros },
            DueKind::Erasure => DuePurpose::Erase { due_at_micros: Some(at_micros) },
            DueKind::AfterErase => {
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded) };
                DuePurpose::AfterErase(after_erase_payload(marker, &payload)?)
            }
            DueKind::ScopeJob => {
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded) };
                let due: crate::due::ScopeJobDue = serde_json::from_str(&payload).map_err(|_| malformed("scoped-erase job payload"))?;
                if !marker.names_scope_job(db()?, &due) {
                    return Err(malformed("matching scoped-erase job payload"));
                }
                DuePurpose::ScopeJob { due, at_micros }
            }
            DueKind::ReactionConversion => {
                let (db, enrollment, generation) = marker.reaction_conversion_subject()
                    .ok_or_else(|| malformed("reaction conversion"))?;
                let _permit = self.wake_permits.acquire().await.expect("semaphore open");
                return self.executor.convert_reaction_firings(db, enrollment, generation).await;
            }
            DueKind::IndexExpiry => {
                let db = db()?;
                let Some(payload) = timers.marker_name(claimed).await? else { return Ok(FireOutcome::Superseded); };
                let expiry = serde_json::from_str(&payload).map_err(|_| malformed("index stage expiry payload"))?;
                if marker.id != DueMarker::index_expiry(marker.pool.clone(), db, &expiry).id {
                    return Err(malformed("matching index stage expiry payload"));
                }
                let _permit = self.wake_permits.acquire().await.expect("semaphore open");
                return self.executor.maintain(db, &MaintenanceWork::ExpireIndex(expiry)).await;
            }
            DueKind::Maintenance => {
                let _permit = self.wake_permits.acquire().await.expect("semaphore open");
                return self.executor.maintain(db()?, &MaintenanceWork::Pass).await;
            }
            DueKind::Collect => DuePurpose::Collect { due_at_micros: Some(at_micros) },
            DueKind::Sweep => DuePurpose::Sweep { at_micros },
            DueKind::PinExpiry => DuePurpose::PinExpiry { at_micros },
            DueKind::RowExpiry => DuePurpose::RowExpiry { at_micros },
        };
        self.fire_purpose(db()?, &purpose).await
    }

    async fn holds_due_for_move(&self, marker: &DueMarker) -> Result<bool> {
        match marker.moving_database() {
            Some(db) => self.executor.holds_due_for_move(db).await,
            None => Ok(false),
        }
    }
}

fn row_payload(marker: &DueMarker, payload: &str) -> Result<(Db, RowDeadlineDue)> {
    let (db, event_id) = marker.row_deadline_subject().ok_or_else(|| malformed(marker, "row deadline"))?;
    let timer: rtdb_row_deadlines::RowDeadlineTimer =
        serde_json::from_str(payload).map_err(|_| malformed(marker, "row deadline payload"))?;
    row_deadlines::require_home_target(timer.target)?;
    if timer.event_id != event_id {
        return Err(malformed(marker, "matching row deadline payload"));
    }
    Ok((db, RowDeadlineDue::from(&timer)))
}

fn after_erase_payload(marker: &DueMarker, payload: &str) -> Result<crate::due::AfterErase> {
    let after = crate::due::AfterErase::decode_invitation(payload)
        .map_err(|_| malformed(marker, "erase follow-up payload"))?
        .ok_or_else(extension_required)?;
    let db = marker.db().ok_or_else(|| malformed(marker, "database"))?;
    if !marker.names_after_erase(db, &after) {
        return Err(malformed(marker, "matching erase follow-up payload"));
    }
    Ok(after)
}

fn malformed(marker: &DueMarker, what: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::DUE_KEY, format!("{} names no {what}", marker.key()))
}

pub(super) fn extension_required() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::EXTENSION_UNSUPPORTED, "The due work requires its runtime extension")
}
