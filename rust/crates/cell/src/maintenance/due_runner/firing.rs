//! Orders each fired invitation under its renewing claim through settlement.

use std::panic::AssertUnwindSafe;
use rtdb_effects::HeldSince;

use super::{*, limits::within_limits};
use crate::maintenance::due_queue::Retimed;
use super::claim_step::fired_outcome;
use crate::maintenance::attempt_step::{Failing, Tried, Tries, failing_for, tries_after};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod firing_step;

use firing_step::{Refused, clocks_apart, time_left, whole_minutes};

/// A host suspend can consume the whole claim without advancing the renewal timer.
const CLAIM_WATCH: Duration = Duration::from_secs(5);

impl DueRunner {
    pub async fn fire_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
            let _permit = if !purpose.is_pool_level() {
                let Some(permit) = self.wake_permit().await else { return Ok(FireOutcome::NotYet) };
                Some(permit)
            } else {
                None
            };
            self.executor.run_purpose(db, purpose).await
    }

    /// One of the node's places for acts that wake a database, or `None` once none came free for one escalation ceiling. The
    /// acts that hold them can hang, so the caller goes back unstarted. The act keeps the place until it returns or is
    /// dropped, even across promotion.
    async fn wake_permit(&self) -> Option<tokio::sync::SemaphorePermit<'_>> {
        tokio::select! {
            biased;
            permit = permit(&self.wake_permits) => Some(permit),
            () = self.monotonic.sleep(self.config.escalation_ceiling) => None,
        }
    }

    /// The wait before attempt `attempts + 1` of a failing item ([`crate::maintenance::backoff`]): exponential from the initial backoff, and the required
    /// non-zero escalation ceiling once the item has escalated (T34).
    pub(super) fn retry_delay(&self, attempts: u32) -> Duration {
        match crate::maintenance::backoff::backoff_factor(attempts, self.config.max_attempts) {
            None => self.config.escalation_ceiling,
            Some(factor) => self.config.initial_backoff.saturating_mul(factor).min(self.config.escalation_ceiling),
        }
    }

    /// Poll the local act under the claim and schedule renewal every quarter ceiling.
    /// A timely confirmed renewal moves the successor one ceiling ahead.
    /// An outstanding renewal suspends polling of the act.
    /// Retirement or exhaustion of the measured lease budget returns None without settlement.
    /// A drain that wants the claim back stops the act and settles.
    /// The act runs [`within_limits`], which end every renewal: the act comes first here, so no renewal follows a limit.
    /// Dropping the act releases its local permits but cannot recall a sent request.
    async fn run_claimed(
        &self,
        act: impl std::future::Future<Output = Result<FireOutcome>>,
        mut held: DueWork,
        mut confirmed: HeldSince,
    ) -> Option<(FireOutcome, DueWork)> {
        let timers = self.registers.timers();
        let ceiling = self.config.escalation_ceiling;
        let bounds = self.config.clock_bounds;
        let clock = self.monotonic.as_ref();
        let exhausted = |sent: HeldSince| claim_monotonic_exhausted(sent.elapsed(clock), ceiling, bounds);
        if exhausted(confirmed) {
            tracing::warn!(key = %held.marker.key(), "A due item's initial claim exhausted its safe lease window before start; the act stops");
            return None;
        }
        let subject = held.marker.key();
        // A panic would end the worker of the shard with it, and nobody would count it or learn which due it was.
        let act = AssertUnwindSafe(act).catch_unwind().map(|ended| ended.unwrap_or_else(|_| {
            tracing::error!(target: "rtdb::incident", key = subject.as_str(), "The act of a due panicked; the due backs off and comes again");
            Ok(FireOutcome::Failed { error: "panicked".to_owned() })
        }));
        let act = within_limits(self.monotonic.as_ref(), held.marker.kind, &subject, act);
        tokio::pin!(act);
        let mut next_renew = confirmed.tick().saturating_add(ceiling / 4);
        loop {
            let watch = next_renew.min(clock.now().saturating_add(CLAIM_WATCH));
            tokio::select! {
                biased;
                result = &mut act => {
                    if exhausted(confirmed) { return None; }
                    return Some((act_outcome(result.result, result.stopped_short), held));
                }
                () = self.claims.asked_back() => {
                    if exhausted(confirmed) { return None; }
                    return Some((FireOutcome::GivenBack, held));
                }
                () = clock.sleep_until(watch) => {
                    if exhausted(confirmed) { return None; }
                    let sent = HeldSince::now(clock);
                    if sent.tick() < next_renew { continue; }
                    next_renew = sent.tick().saturating_add(ceiling / 4);
                    let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
                    match timers.retime(&held, now, now.saturating_add(millis(ceiling)), Attempt::Renew).await {
                        Ok(Some(renewed)) => {
                            confirmed = sent;
                            held = renewed.work;
                            if exhausted(confirmed) {
                                tracing::warn!(key = %held.marker.key(), "A due item's delayed renewal exhausted its safe lease window; the act stops");
                                return None;
                            }
                        }
                        Ok(None) => {
                            tracing::warn!(key = %held.marker.key(), "A due item's claim was retired while its act ran; the act stops");
                            return None;
                        }
                        Err(error)
                            if claim_lease_exhausted(
                                confirmed.elapsed(clock),
                                ceiling,
                                bounds,
                                held.marker.at,
                                now,
                            ) =>
                        {
                            tracing::warn!(key = %held.marker.key(), code = %error.code.name, "A due item's claim could not be renewed within its safe lease window; the act stops");
                            return None;
                        }
                        Err(error) => tracing::debug!(key = %held.marker.key(), code = %error.code.name, "A due item's claim renewal failed"),
                    }
                }
            }
        }
    }

    /// Only the winner of the generation CAS enters the claimed act (audit 7 S8).
    /// The indexed successor survives interruption and may need announcement repair.
    /// A returned outcome still needs the move check and conditional settlement.
    pub(crate) async fn fire_work(&self, work: &DueWork, split: bool) -> Result<()> {
        if rtdb_buggify::buggify!("cell_due.runner.yield_before_fire", 120_000) {
            rtdb_effects::yield_now().await;
        }
        let timers = self.registers.timers();
        self.check_payload(work).await?;
        if split && timers.relocate(work).await? {
            return Ok(());
        }
        self.fire_in_place(work).await
    }

    async fn check_payload(&self, work: &DueWork) -> Result<()> {
        let timers = self.registers.timers();
        match work.marker.kind {
            DueKind::AfterErase => {
                if let Some(payload) = timers.current_marker_name(work).await? {
                    after_erase_payload(&work.marker, &payload)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn fire_in_place(&self, work: &DueWork) -> Result<()> {
        let timers = self.registers.timers();
        let read_at = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        if self.stands_ahead(work, read_at) { return self.bring_back(work, read_at).await; }
        if !timers.current(work).await? {
            return Ok(());
        }
        let ceiling = self.config.escalation_ceiling;
        // A place that cannot be read is judged under the claim, where its failure backs off and is counted.
        let held = matches!(self.due_place(&work.marker).await, Ok(DuePlace::Held));
        // A blocked move read must not age the successor outside the measured lease.
        let claim_send = HeldSince::now(self.monotonic.as_ref());
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        if held {
            if let Some(waiting) = timers.retime(work, now, now.saturating_add(millis(ceiling)), Attempt::Wait).await? {
            }
            return Ok(());
        }
        self.claim_and_fire(work, now, claim_send).await
    }

    async fn claim_and_fire(&self, work: &DueWork, now: Millis, claim_send: HeldSince) -> Result<()> {
        let timers = self.registers.timers();
        let ceiling = self.config.escalation_ceiling;
        if rtdb_buggify::buggify!("cell_due.runner.yield_before_claim", 100_000) {
            rtdb_effects::yield_now().await;
        }
        let Some(_counted) = self.claims.take() else { return Ok(()) };
        let Some(claim) = timers.retime(work, now, now.saturating_add(millis(ceiling)), Attempt::Claim { by: &self.node }).await? else {
            return Ok(());
        };
        let Some((outcome, held)) = self
            .run_claimed(self.fire_marker(&work.marker, &claim.work.marker), claim.work.clone(), claim_send)
            .await
        else {
            return Ok(());
        };
        let claim = crate::maintenance::due_queue::Retimed { work: held, ..claim };
        self.finish_claim(work, claim, outcome).await
    }

    async fn finish_claim(&self, work: &DueWork, claim: Retimed, outcome: FireOutcome) -> Result<()> {
        let ceiling = self.config.escalation_ceiling;
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let failed = matches!(&outcome, FireOutcome::Failed { .. } | FireOutcome::NotHandedOver { .. });
        let outcome = if gives_back(self.claims.closed(), failed) { FireOutcome::GivenBack } else { outcome };
        let told = match &outcome {
            FireOutcome::NotHandedOver { .. } => Some(crate::maintenance::due_kind::Told::not_handed_over()),
            _ => work.marker.kind.told(),
        };
        let (fired, again_at, error) = fired_outcome(outcome, now);
        let (after, unread) = self.place_after(work, fired).await;
        let end = claim_end(fired, after);
        self.apply_claim_end(work, &claim, end, now, again_at, told, fired, &error).await?;
        if matches!(end, ClaimEnd::Unsettled) { return unread; }
        Ok(())
    }

    async fn place_after(&self, work: &DueWork, fired: Fired) -> (PlaceAfter, Result<()>) {
        if asks_place(fired) {
            match self.due_place(&work.marker).await {
                Ok(DuePlace::Here) => (PlaceAfter::Here, Ok(())),
                Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Away, Ok(())),
                Err(error) => (PlaceAfter::Unread, Err(error)),
            }
        } else {
            (PlaceAfter::Unread, Ok(()))
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_claim_end(
        &self, work: &DueWork, claim: &Retimed, end: ClaimEnd, now: Millis, again_at: Millis,
        told: Option<crate::maintenance::due_kind::Told>, fired: Fired, error: &str,
    ) -> Result<()> {
        let timers = self.registers.timers();
        let ceiling = self.config.escalation_ceiling;
        match end {
            ClaimEnd::Discharge => timers.settle(&claim.work, now).await?,
            ClaimEnd::AtTime => {
                timers.retime_fire(&claim.work, now, again_at, Attempt::Succeeded).await?;
            }
            ClaimEnd::AfterClaim => {
                timers.retime_fire(&claim.work, now, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;
            }
            ClaimEnd::AtOnce => {
                timers.retime_fire(&claim.work, now, now, Attempt::Wait).await?;
            }
            ClaimEnd::AfterReview => {
                timers.retime_fire(&claim.work, now, now.saturating_add(millis(BUCKET_REVIEW_EVERY)), Attempt::Wait).await?;
            }
            ClaimEnd::Unsettled => {}
            ClaimEnd::BackOff => self.back_off(work, claim, now, told, fired, error).await?,
        }
        Ok(())
    }

    async fn back_off(
        &self, work: &DueWork, claim: &Retimed, now: Millis, told: Option<crate::maintenance::due_kind::Told>, fired: Fired, error: &str,
    ) -> Result<()> {
        let timers = self.registers.timers();
        let handover = matches!(fired, Fired::NotHandedOver);
        let attempts = u32::from(claim.failures) + 1;
        let delay = self.retry_delay(attempts);
        let escalated = crate::maintenance::backoff::escalated(attempts, self.config.max_attempts);
        let retried = timers.retime_fire(&claim.work, now, now.saturating_add(millis(delay)), Attempt::Retry { now }).await?;
        let Failing { before, failing } = retried.as_ref().map_or(Failing { before: 0, failing: 0 }, |retried| retried.failing);
        // An act can run for an hour, so a due can be overdue after two failures.
        let overdue = told.is_some_and(|told| told.tells(before, failing));
        if let Some(retried) = retried {
            self.failures.record(work.marker.kind, retried.failures, overdue);
        }
        if firing_step::warns(escalated, overdue) {
            tracing::warn!(key = %work.marker.key(), kind = work.marker.kind.as_str(), attempts, minutes = failing / 60_000, overdue, handover, code = error, "A due item escalated");
        } else {
            tracing::debug!(key = %work.marker.key(), attempts, code = error, "A due item backs off");
        }
        Ok(())
    }

    /// Counts a due that this node could not even claim, or could not settle, and forgets it once it fired. Such a due writes
    /// nothing, so what it carries says nothing of these failures, and they are kept here on the clock that never jumps. None of
    /// its alerts can tell either, so every kind tells as one that no pool takes. A next owner of the shard begins to count anew.
    pub(super) fn refusals(&self, due: &DueMarker, refused: Option<&Anomaly>) {
        let key = (due.kind, due.subject().to_owned());
        let mut held = self.refused.lock();
        let Some(error) = refused else {
            held.remove(&key);
            return;
        };
        let now = millis(self.monotonic.now().saturating_duration_since(self.began));
        // The shard comes again within seconds, so one that was silent for longer went to another node.
        held.retain(|_, tries| firing_step::still_counts(tries.last, now, REFUSED_WITHIN));
        let prior = held.get(&key).copied().unwrap_or(Tries { failures: 0, first: None, last: None });
        let tries = tries_after(prior, Tried::Failed { now });
        held.insert(key, tries);
        drop(held);
        let Failing { before, failing } = failing_for(prior, tries);
        let overdue = crate::maintenance::due_kind::Told::not_handed_over().tells(before, failing);
        self.failures.record(due.kind, tries.failures, overdue);
        if overdue {
            tracing::warn!(key = %due.key(), kind = due.kind.as_str(), attempts = tries.failures, minutes = whole_minutes(failing), overdue, code = error.code.name, "A due item escalated");
        }
    }

    /// Whether `work` stands further ahead than its whole wait, by more than two clocks of the cell may lie apart.
    pub(super) fn stands_ahead(&self, work: &DueWork, now: Millis) -> bool {
        let bounds = self.config.clock_bounds;
        work.stands_ahead(now, millis(Duration::from_micros(clocks_apart(bounds.max_ahead_us, bounds.max_behind_us))))
    }

    /// Lets a due whose time a wrong clock set wait from now on, and tells an operator. If the clock of this node is the wrong
    /// one, the due fires early by the others. Every act judges its own time again, by the keepers or by what is stored.
    async fn bring_back(&self, work: &DueWork, now: Millis) -> Result<()> {
        let timers = self.registers.timers();
        let Some(back) = timers.bring_back(work, now).await? else {
            // Another generation stands, or none, and this invitation goes.
            return timers.current(work).await.map(drop);
        };
        tracing::error!(target: "rtdb::incident", key = %work.marker.key(), kind = work.marker.kind.as_str(),
            ahead_minutes = whole_minutes(time_left(work.marker.at, now)), waits_millis = time_left(back.marker.at, now),
            "A due stood further ahead than it was to wait, so the clock of the node that set it or of this one is wrong; it waits from now on");
        Ok(())
    }


    /// Fires what `marker` names as its due purpose (Pass C §3.3).
    ///
    /// `claimed` is the successor the fire's claim indexed. The claim's CAS removed `marker`'s own entry from its subject
    /// index and carried the entry's body (payload, deadline) onto `claimed`, so every body read goes
    /// through `claimed`, and register disposal names `claimed`, the invitation that is armed while the fire runs.
    ///
    /// A renewal can move the claimed key before a body is read. So an absent body answers [`FireOutcome::NotYet`]: the item
    /// stands under its successor, and only its act discharges it.
    pub(super) async fn fire_marker(&self, marker: &DueMarker, claimed: &DueMarker) -> Result<FireOutcome> {
        if rtdb_buggify::buggify!("cell_due.runner.yield_before_marker", 100_000) {
            rtdb_effects::yield_now().await;
        }
        match self.due_place(marker).await? {
            DuePlace::Here => {}
            DuePlace::Held => return Ok(FireOutcome::NotYet),
            DuePlace::Elsewhere(pool) => {
                return Ok(self.hand_over(claimed, &pool).await
                    .unwrap_or_else(|error| FireOutcome::NotHandedOver { error: error.code.name.to_owned() }));
            }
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
            DueKind::ForkEdge => {
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                let payload = body.name().ok_or_else(|| malformed("fork edge"))?;
                let mut parts = payload.split(':');
                let parent = parts.next().and_then(|value| Uuid::try_parse(value).ok())
                    .ok_or_else(|| malformed("fork parent"))?;
                let attempt = parts.next().and_then(|value| Uuid::try_parse(value).ok())
                    .ok_or_else(|| malformed("fork edge attempt"))?;
                let expires_at = parts.next().and_then(|value| value.parse::<i64>().ok())
                    .ok_or_else(|| malformed("fork edge expiry"))?;
                if parts.next().is_some() || marker.id != format!("{}.{}", db()?, attempt.simple()) {
                    return Err(malformed("fork edge payload"));
                }
                DuePurpose::ForkEdge { parent, attempt, at_micros: expires_at }
            }
            DueKind::LateBirth => {
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                let payload = body.name().ok_or_else(|| malformed("late birth"))?;
                let (timer, import) = payload.strip_suffix(":import").map_or((payload, false), |timer| (timer, true));
                let (attempt, at_micros) = timer.split_once(':')
                    .and_then(|(attempt, at)| Some((Uuid::try_parse(attempt).ok()?, at.parse::<i64>().ok()?)))
                    .ok_or_else(|| malformed("late birth"))?;
                if marker.id != format!("{}.{}", db()?, attempt.simple()) {
                    return Err(malformed("late birth attempt"));
                }
                DuePurpose::LateBirth { attempt, at_micros, import }
            }
            DueKind::Unbound => {
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                let at_micros = match body.name() {
                    Some(payload) => payload.parse::<i64>().map_err(|_| malformed("unbound expiry"))?,
                    None => at_micros,
                };
                DuePurpose::Unbound { at_micros }
            }
            DueKind::Awake => DuePurpose::Awake { at_micros },
            DueKind::Dispose => {
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                DuePurpose::Dispose { at_micros: body.failing_since().unwrap_or(marker.at).saturating_mul(1_000) }
            }
            DueKind::Erasure => DuePurpose::Erase { due_at_micros: Some(at_micros) },
            DueKind::AfterErase => {
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                use rtdb_history::attachment::due::AfterErasePurpose;
                let after = after_erase_payload(marker, body.name().ok_or_else(|| malformed("erase follow-up payload"))?)?;
                if matches!(after.purpose, AfterErasePurpose::ReviewArchive { .. } | AfterErasePurpose::DestroyFrames { .. }) {
                    // A renewable claim otherwise lets one stalled review monopolize
                    // its shard. Cancellation leaves all unproved work outstanding.
                    let review = DuePurpose::AfterErase(after);
                    tokio::select! {
                        biased;
                        () = self.monotonic.sleep(self.config.escalation_ceiling) => return Ok(FireOutcome::NotYet),
                        result = self.fire_purpose(db()?, &review) => return result,
                    }
                }
                DuePurpose::AfterErase(after)
            }
            DueKind::ScopeJob => {
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                let due: rtdb_history::attachment::due::ScopeJobDue = body.name().and_then(|payload| serde_json::from_str(payload).ok())
                    .ok_or_else(|| malformed("scoped-erase job payload"))?;
                if !marker.names_scope_job(db()?, &due) {
                    return Err(malformed("matching scoped-erase job payload"));
                }
                DuePurpose::ScopeJob { due, at_micros }
            }
            DueKind::IndexActivation => {
                let db = db()?;
                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };
                let expiry = body.name().and_then(|payload| serde_json::from_str(payload).ok())
                    .ok_or_else(|| malformed("index stage expiry payload"))?;
                if marker.id != DueMarker::index_activation(marker.pool.clone(), db, &expiry).id {
                    return Err(malformed("matching index stage expiry payload"));
                }
                let Some(_permit) = self.wake_permit().await else { return Ok(FireOutcome::NotYet) };
                return self.executor.maintain(db, &MaintenanceWork::ActivateIndex(expiry)).await;
            }
            DueKind::Maintenance => {
                let Some(_permit) = self.wake_permit().await else { return Ok(FireOutcome::NotYet) };
                return self.executor.maintain(db()?, &MaintenanceWork::Pass).await;
            }
            DueKind::FinishErase => {
                let Some(_permit) = self.wake_permit().await else { return Ok(FireOutcome::NotYet) };
                return self.executor.maintain(db()?, &MaintenanceWork::FinishErase).await;
            }
            DueKind::Restore => {
                let due_since = timers.marker_deadline(claimed).await?;
                let Some(_permit) = self.wake_permit().await else { return Ok(FireOutcome::NotYet) };
                return self.executor.settle_restore(db()?, due_since).await;
            }
            DueKind::Collect => DuePurpose::Collect { due_at_micros: Some(at_micros) },
            DueKind::PinExpiry => DuePurpose::PinExpiry { at_micros },
            DueKind::RowExpiry => DuePurpose::RowExpiry { at_micros },
        };
        self.fire_purpose(db()?, &purpose).await
    }

    async fn due_place(&self, marker: &DueMarker) -> Result<DuePlace> {
        match marker.moving_database() {
            Some(db) => self.executor.due_place(db).await,
            None => Ok(DuePlace::Here),
        }
    }

    /// Arms the due in the pool that holds its database. It ends here only after that, and under the claim: a move that
    /// brings the database back arms its dues here again and marks the claim, and then the settlement keeps the due.
    ///
    /// This node asks a node of that pool, which arms the due from its own records. What the head of the database names is
    /// armed there already, by the adoption that moved the head, so it ends here at once ([`crate::maintenance::asked_dues`]).
    ///
    /// A failure is an attempt that failed, so it backs off and is told ([`FireOutcome::NotHandedOver`]).
    async fn hand_over(&self, claimed: &DueMarker, pool: &Pool) -> Result<FireOutcome> {
        let Some(due) = self.registers.timers().claimed_due(claimed).await? else { return Ok(FireOutcome::NotYet) };
        let db = claimed.moving_database().ok_or_else(|| malformed(claimed, "database"))?;
        let placed = self.registers.arm_database_dues(&self.cell, db, Some(pool), &[due]).await?;
        Ok(if placed == self.pool { FireOutcome::NotYet } else { FireOutcome::HandedOver })
    }
}

/// What the act of a due answered, as its settlement takes it.
fn act_outcome(answer: Result<FireOutcome>, stopped_short: bool) -> FireOutcome {
    match answer {
        Ok(outcome) => {
            let went_on = matches!(outcome, FireOutcome::Done | FireOutcome::NotYet | FireOutcome::Later { .. });
            // It stopped as it was asked and owes the rest, so nothing it answered ends the due.
            if firing_step::owes_rest(stopped_short, went_on) { FireOutcome::Later { at: 0 } } else { outcome }
        }
        Err(error) => {
            let unsettled = error.code.is_one_of(&[
                rtdb_log::errors::MOVING, rtdb_log::errors::RESUMING, rtdb_log::errors::REFUSED_BUSY, rtdb_log::errors::LOG_BUSY,
            ]);
            match firing_step::refused_as(error.code == rtdb_cell_registers::errors::TURN_KEPT, unsettled) {
                Refused::NotYet => FireOutcome::NotYet,
                Refused::Deferred => FireOutcome::Deferred,
                // The reason is logged, so it names the code alone: a message can quote what the act read.
                Refused::Failed => FireOutcome::Failed { error: error.code.name.to_owned() },
            }
        }
    }
}


fn after_erase_payload(marker: &DueMarker, payload: &str) -> Result<rtdb_history::attachment::due::AfterErase> {
    let after = rtdb_history::attachment::due::AfterErase::decode_invitation(payload)
        .map_err(|_| malformed(marker, "erase follow-up payload"))?
        .ok_or_else(extension_required)?;
    let db = marker.db().ok_or_else(|| malformed(marker, "database"))?;
    if !marker.names_after_erase(db, &after) {
        return Err(malformed(marker, "matching erase follow-up payload"));
    }
    Ok(after)
}

fn malformed(marker: &DueMarker, what: &str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, format!("{} names no {what}", marker.key()))
}

pub(super) fn extension_required() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::EXTENSION_UNSUPPORTED, "The due work requires its runtime extension")
}

/// What a holder leaves unused of a claim of `ceiling` ([`super::lease_step`]).
fn skew_budget(ceiling: Duration, bounds: rtdb_domain::lapse::ClockBounds) -> Duration {
    let micros = firing_step::micros_held(ceiling.as_micros());
    Duration::from_micros(super::lease_step::unused(micros, clocks_apart(bounds.max_ahead_us, bounds.max_behind_us)))
}

/// Whether elapsed time since the send of the last confirmed claim or renewal has exhausted the safe holder lease
/// window under `bounds`: reserves at least `max(ceiling / 2, bounds.max_ahead_us + bounds.max_behind_us)` for
/// cross-node wall skew plus two-sided `bounds.max_rate_ppm` rate drift and timer precision. Invalid bounds or a
/// cross-node skew band `>= ceiling` fail closed (`true`).
fn claim_monotonic_exhausted(
    elapsed: Duration,
    ceiling: Duration,
    bounds: rtdb_domain::lapse::ClockBounds,
) -> bool {
    let holds = bounds.is_valid().then(|| {
        rtdb_domain::lapse::holder_lease_holds(elapsed, ceiling, skew_budget(ceiling, bounds), bounds.max_rate_ppm)
    });
    firing_step::is_spent(holds)
}

/// Whether a failed claim renewal must stop the running act: either suspend-aware monotonic elapsed time since the last
/// confirmed send exhausted the safe lease window (immune to host wall-clock backwards jumps and host suspend), or
/// wall-clock remaining time fell to the reserved skew budget or less (conservative under forward wall-clock skew).
fn claim_lease_exhausted(
    elapsed: Duration,
    ceiling: Duration,
    bounds: rtdb_domain::lapse::ClockBounds,
    marker_at: Millis,
    wall_now: Millis,
) -> bool {
    let skew_budget = skew_budget(ceiling, bounds);
    claim_monotonic_exhausted(elapsed, ceiling, bounds)
        || super::lease_step::spent(marker_at, wall_now, millis(skew_budget))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_domain::lapse::ClockBounds;
    use rtdb_domain::lapse::held_for;

    use rtdb_effects::deterministic::SuspendClock;

    async fn claimed() -> (DueRunner, Arc<SuspendClock>, DueWork) {
        let clock = Arc::new(SuspendClock::default());
        let mut runner = super::super::tests::standard_runner();
        runner.monotonic = clock.clone();
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(80)));
        let timers = runner.registers.timers();
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 1).await.unwrap().pop().unwrap();
        let claim = timers.retime(&work, 0, 60_000, Attempt::Claim { by: &runner.node }).await.unwrap().unwrap();
        (runner, clock, claim.work)
    }

    #[tokio::test(start_paused = true)]
    async fn a_ready_act_cannot_settle_after_suspending_through_its_claim() {
        let (runner, clock, work) = claimed().await;
        let sent = HeldSince::now(clock.as_ref());
        let act = async {
            clock.suspend(runner.config.escalation_ceiling);
            Ok(FireOutcome::Done)
        };
        assert!(runner.run_claimed(act, work, sent).await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_pending_act_loses_its_claim_on_the_first_watch_after_suspend() {
        let (runner, clock, work) = claimed().await;
        let sent = HeldSince::now(clock.as_ref());
        assert!(CLAIM_WATCH * 2 < runner.config.escalation_ceiling / 4);
        let running = runner.run_claimed(std::future::pending(), work, sent);
        tokio::pin!(running);
        assert!(futures::poll!(&mut running).is_pending());
        tokio::time::advance(CLAIM_WATCH).await;
        assert!(futures::poll!(&mut running).is_pending());
        clock.suspend(runner.config.escalation_ceiling);
        tokio::time::advance(CLAIM_WATCH).await;
        assert!(matches!(futures::poll!(&mut running), std::task::Poll::Ready(None)));
    }

    #[test]
    fn a_backwards_wall_clock_jump_cannot_extend_an_expired_due_claim() {
        let ceiling = Duration::from_secs(60);
        let bounds = ClockBounds::DEFAULT;
        let marker_at = 1_060_000;
        // Host wall clock jumped backwards by 120 seconds (so wall says 180s remain!),
        // but monotonic elapsed time since the last confirmed renewal send reached 30s.
        let jumped_back_wall = 880_000;
        assert!(
            claim_lease_exhausted(Duration::from_secs(30), ceiling, bounds, marker_at, jumped_back_wall),
            "monotonic lease guard stops the act even when host wall clock jumped backwards",
        );
    }

    #[test]
    fn a_forward_wall_skew_or_rate_margin_boundary_stops_conservatively() {
        let ceiling = Duration::from_secs(60);
        let bounds = ClockBounds::DEFAULT;
        let marker_at = 1_060_000;
        // Inside both monotonic safe window and wall remaining: keep running.
        assert!(!claim_lease_exhausted(Duration::from_secs(15), ceiling, bounds, marker_at, 1_015_000));
        // Wall clock jumped forward so <= ceiling/2 remains: stop conservatively.
        assert!(claim_lease_exhausted(Duration::from_secs(15), ceiling, bounds, marker_at, 1_030_000));
        // Inside monotonic 30s minus ~31ms rate+precision margin: still holds; at 30s: exhausted.
        assert!(!claim_monotonic_exhausted(Duration::from_millis(29_960), ceiling, bounds));
        assert!(claim_monotonic_exhausted(Duration::from_secs(30), ceiling, bounds));
    }

    #[test]
    fn host_suspend_high_rate_ppm_and_wide_cross_node_skew_bound_due_claims() {
        let ceiling = Duration::from_secs(60);
        // Host suspended 35s while monotonic paused at 1s: boot clock catches the suspend.
        let elapsed = held_for(Duration::from_secs(1), Some(Duration::from_secs(100)), Some(Duration::from_secs(135)));
        assert_eq!(elapsed, Duration::from_secs(35));
        assert!(claim_monotonic_exhausted(elapsed, ceiling, ClockBounds::DEFAULT));
        // Boot clock regression or disappearance after send fails closed.
        assert_eq!(held_for(Duration::from_secs(1), Some(Duration::from_secs(100)), Some(Duration::from_secs(99))), Duration::MAX);
        assert_eq!(held_for(Duration::from_secs(1), Some(Duration::from_secs(100)), None), Duration::MAX);

        // Higher rate error (3000 ppm) tightens the monotonic lease window compared to 500 ppm.
        let high_rate = ClockBounds::new(500_000, 1_500_000, 3_000).unwrap();
        assert!(!claim_monotonic_exhausted(Duration::from_millis(29_900), ceiling, ClockBounds::DEFAULT));
        assert!(claim_monotonic_exhausted(Duration::from_millis(29_900), ceiling, high_rate));

        // Cross-node skew band (40s > ceiling/2 = 30s) shrinks safe claim budget to < 20s.
        let wide_skew = ClockBounds::new(5_000_000, 35_000_000, 500).unwrap();
        assert!(!claim_monotonic_exhausted(Duration::from_secs(19), ceiling, wide_skew));
        assert!(claim_monotonic_exhausted(Duration::from_secs(20), ceiling, wide_skew));

        // Cross-node skew band >= ceiling fails closed immediately.
        let excessive_skew = ClockBounds::new(10_000_000, 50_000_000, 500).unwrap();
        assert!(claim_monotonic_exhausted(Duration::ZERO, ceiling, excessive_skew));
    }
}
