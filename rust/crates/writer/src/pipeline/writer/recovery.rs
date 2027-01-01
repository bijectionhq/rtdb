//! Settles interrupted appends and restores the writer from its own log.
//!
//! The backend holds the fence and the roll. So a recovery asks what became of each claim, checks that the log still names this
//! writer, and replays the log to its end. A writer that finds another one in its place withdraws.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lasting;
pub(in crate::pipeline) mod space;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_step;
pub(in crate::pipeline) use cursor::{Serving, Tip};

use rtdb_value::error::public;

use super::*;
use crate::home_log::{LogSeat, Unsettled, ends_writer};
use failure::{AttemptFailureKind, LocalResetContext, RecoveryDispositionKind, RefusalKind};
use lasting::{Attempt, Failing};
use rtdb_value::outcome::OutcomeEffect;
use recovery_step::{self as step, Advice, Hears};

/// A durable decision can reserve a slot beyond the last log frame.
pub(super) fn resume_position(stream: FrameCoordinates, head: Lsn, through: Version) -> Result<(Version, Lsn)> {
    let stream = stream.require_aligned()?;
    let current = stream.version(head)?;
    let (decided, next) = cursor::after(head.0, current.0, through.0)
        .ok_or_else(rtdb_log::errors::exhausted)?;
    stream.version(Lsn(next))?;
    Ok((Version(decided), Lsn(next)))
}

/// How long the writer has failed to recover, and what stopped it last. The writer, its published status and the timer beside
/// its turns share it, so a writer that hangs while it recovers is judged and shown as well.
#[derive(Clone, Default)]
pub(in crate::pipeline) struct RecoveryWatch(Arc<Watch>);

#[derive(Default)]
struct Watch {
    watched: std::sync::Mutex<Watched>,
    /// A recovery began, so the timer has a time to wait for.
    began: tokio::sync::Notify,
}

#[derive(Default)]
struct Watched {
    /// The start of the clock that `failing` counts on.
    origin: Option<bijection_effects::Tick>,
    failing: Option<Failing>,
    refused: Option<Anomaly>,
}

impl Watched {
    /// Judges `attempt` at `now`. Where an operator has to be told, it answers what stops the recovery and how long it lasts.
    fn judge_at(&mut self, now: bijection_effects::Tick, attempt: Attempt, refused: Option<&Anomaly>) -> Option<(Anomaly, u64)> {
        let at = self.at(now);
        let after = lasting::after(self.failing, attempt, at);
        self.failing = after.failing;
        if let Some(refused) = refused { self.refused = Some(refused.clone()); }
        let failing = after.failing.filter(|_| after.tell)?;
        Some((self.refused.clone().unwrap_or_else(unanswered), step::lasted(at, failing.since)))
    }

    fn at(&mut self, now: bijection_effects::Tick) -> u64 {
        let origin = *self.origin.get_or_insert(now);
        step::clock_nanos(now.saturating_duration_since(origin).as_nanos())
    }
}

impl RecoveryWatch {
    fn watched(&self) -> std::sync::MutexGuard<'_, Watched> { self.0.watched.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

    /// What stops a recovery that an operator was told of. `None` once the writer serves again.
    pub(in crate::pipeline) fn told(&self) -> Option<Anomaly> {
        let watched = self.watched();
        watched.failing.filter(|failing| step::operator_knows(failing.serves, failing.told))?;
        Some(watched.refused.clone().unwrap_or_else(unanswered))
    }

    /// The time `now` on the clock of this watch.
    fn elapsed(&self, now: bijection_effects::Tick) -> u64 { self.watched().at(now) }

    /// The writer serves again. A failure soon after goes on where this recovery began.
    fn serves(&self, now: bijection_effects::Tick) {
        let mut watched = self.watched();
        let at = watched.at(now);
        watched.failing = lasting::after(watched.failing, Attempt::Serves, at).failing;
        watched.refused = None;
    }

    /// No writer is on the seat.
    pub(in crate::pipeline) fn over(&self) {
        let mut watched = self.watched();
        watched.failing = lasting::after(watched.failing, Attempt::Over, 0).failing;
        watched.refused = None;
    }
}

/// What the caller of a write hears that was `refused`, where `stopped` keeps the writer of this database from recovering or
/// `stuck` keeps its log from giving space back. What the refusal leaves unknown stays unknown.
pub(in crate::pipeline) fn told_why(refused: Anomaly, stopped: Option<Anomaly>, stuck: Option<Anomaly>) -> Anomaly {
    let hears = step::hears(lasting::hears_why(stopped.is_some(), &refused.kind), lasting::hears_of_space(stuck.is_some(), &refused.kind, refused.code.detail));
    let (cannot, cause) = match hears {
        Hears::Recovery => ("recover", stopped),
        Hears::Space => ("free space in its log, which is full", stuck),
        Hears::Refusal => return refused,
    };
    let Some(cause) = cause else { return refused };
    let told = Anomaly::from_code(crate::errors::WRITES_STOPPED,
        format!("The writer of this database cannot {cannot} ({}), and an operator was told. This attempt was not taken", cause.code.name))
        .with_context("cause", cause.code.name.into());
    told.in_place_of(&refused)
}

/// What stands for the refusal of a recovery whose first attempt has not ended.
fn unanswered() -> Anomaly {
    Anomaly::from_code(crate::errors::RECOVERY_UNANSWERED, "No attempt of this recovery has ended yet")
}

/// The refusal names a head or a segment that another step has replaced since.
fn moved(refused: &Anomaly) -> bool {
    refused.code.is_one_of(&[
        rtdb_log::errors::LOG_CONFLICT, rtdb_log::errors::REFUSED_CONFLICT, rtdb_log::errors::REFUSED_FORBIDDEN,
        rtdb_log::errors::REFUSED_NOT_FOUND,
    ])
}

fn may_pass(refused: &Anomaly) -> bool { lasting::passes(&refused.kind, refused.code.detail, moved(refused)) }

/// What an operator does about a refusal of the writer. `waiting` stands for one that may pass by itself.
fn advice(refused: &Anomaly, waiting: &'static str) -> &'static str {
    match step::advised(may_pass(refused), refused.code == rtdb_frame_evidence::errors::REPLICATION_DIFFERS) {
        Advice::Wait => waiting,
        Advice::OtherPolicy => "Another replication policy than the one of this node wrote the log of this database. Nothing is damaged. Open the \
            database on a deployment with the policy that wrote it: a restart of this one changes nothing",
        Advice::KeepAndReport => "The writer tries again, but this refusal does not pass by itself. Keep the head of the database, its objects and the \
            disks of its keepers as they are, and contact the developers with this line",
    }
}

/// Judges the recovery of a writer when it begins, when an attempt begins or ends, and by a timer beside all that the writer
/// does ([`lasting`]).
pub(super) struct RecoveryWatcher {
    watch: RecoveryWatch,
    space: SpaceWatch,
    clock: Arc<dyn bijection_effects::Monotonic>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    database: uuid::Uuid,
}

impl RecoveryWatcher {
    /// The writer at `epoch` stopped deciding, for `failure` where one is known.
    fn began(&self, epoch: u64, failure: Option<&Anomaly>) {
        if let Some(failure) = failure { self.watch.watched().refused = Some(failure.clone()); }
        self.runs(epoch);
    }

    /// The writer at `epoch` recovers, and no attempt that began has ended since.
    fn runs(&self, epoch: u64) {
        self.judge(Attempt::Unfinished { epoch, passes: true }, None);
        self.watch.0.began.notify_one();
    }

    /// An attempt of the writer at `epoch` ended with `recovered`. `recovering` says that the writer still recovers.
    fn ended(&self, epoch: u64, recovered: &Result<()>, recovering: bool) {
        match recovered {
            Err(refused) if recovering => {
                self.judge(Attempt::Unfinished { epoch, passes: may_pass(refused) }, Some(refused));
            }
            _ => self.watch.serves(self.clock.now()),
        }
    }

    /// Runs `turns`, all that the writer does, and judges its recovery whenever that is due. So a writer that hangs in any of
    /// its acts while it recovers is told of, and so is an act that frees log space.
    pub(super) async fn beside<T>(&self, turns: impl Future<Output = T>) -> T {
        let mut turns = std::pin::pin!(turns);
        loop {
            tokio::select! {
                biased;
                ended = &mut turns => return ended,
                () = self.due() => self.ask(),
            }
        }
    }

    fn ask(&self) {
        let failing = self.watch.watched().failing.filter(|failing| step::still_fails(failing.serves));
        if let Some(failing) = failing { self.judge(Attempt::Unfinished { epoch: failing.epoch, passes: true }, None); }
        self.ask_space(self.watch.elapsed(self.clock.now()));
    }

    fn judge(&self, attempt: Attempt, refused: Option<&Anomaly>) {
        let told = self.watch.watched().judge_at(self.clock.now(), attempt, refused);
        if let Some((stopped, lasted)) = told { self.tell(&stopped, lasted); }
    }

    /// Ends once a recovery or an act that frees log space has to be judged although nothing was heard of it.
    async fn due(&self) {
        loop {
            let due = self.next_due();
            let began = self.watch.0.began.notified();
            tokio::select! {
                () = self.reached(due) => return,
                () = began => {}
            }
        }
    }

    /// When the next judgement is due that nothing else brings about.
    fn next_due(&self) -> Option<bijection_effects::Tick> {
        let mut watched = self.watch.watched();
        let origin = *watched.origin.get_or_insert(self.clock.now());
        let recovery = watched.failing.filter(|failing| step::still_fails(failing.serves)).map(lasting::judged_next);
        step::next_judgement(recovery, self.space.judged_next())
            .map(|due| origin.saturating_add(std::time::Duration::from_nanos(due)))
    }

    /// Ends at `due`, and never where nothing is due.
    async fn reached(&self, due: Option<bijection_effects::Tick>) {
        match due {
            Some(due) => self.clock.sleep_until(due).await,
            None => std::future::pending().await,
        }
    }

    /// The code of the refusal goes into the line, and not its text, which can quote a row.
    fn tell(&self, stopped: &Anomaly, lasted_ns: u64) {
        let advice = advice(stopped, "Look at the keepers, the object store and the key home, and at the load of the node: \
            the recovery goes on by itself once they answer");
        self.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::RECOVERY_REFUSED_TOTAL, crate::errors::RECOVERY_REFUSED.name,
            format!("{}. The writer of this database has not recovered for {} seconds, or fails again within a minute of each \
                recovery. The database takes no write until a recovery holds. What was acknowledged stays committed, and \
                the callers of the last writes were told that their outcome is unknown. Do not reset or drop the database, and do not declare a loss. {advice}",
                stopped.code.name, step::whole_seconds(lasted_ns)),
        ).with_database(self.database.to_string()));
        tracing::warn!(metric = crate::incidents::RECOVERY_REFUSED_TOTAL, database = %self.database, code = %stopped.code.name,
            "The writer can not finish its recovery");
    }
}

impl WriterCore {
    pub(super) fn recovery_watcher(&self) -> RecoveryWatcher {
        RecoveryWatcher {
            watch: self.recovery_watch.clone(),
            space: self.space_watch.clone(),
            clock: self.monotonic(),
            incidents: Arc::clone(&self.options.incidents),
            database: self.options.database,
        }
    }

    /// The writer stopped deciding until it recovers. The time counts from here, before anything is tried.
    fn note_recovery_began(&self, failure: Option<&Anomaly>) {
        if let Some(epoch) = self.recovering_epoch() { self.recovery_watcher().began(epoch, failure); }
    }

    fn recovering_epoch(&self) -> Option<u64> {
        self.seat.phase.writer().filter(|_| self.seat.phase.recovering()).map(|writer| writer.writer_epoch.epoch.0)
    }
}

impl AttemptFailureKind {
    fn of(error: &AttemptError) -> Self {
        match error {
            AttemptError::BeforeAppend(_) => Self::Unsent,
            AttemptError::Local(_) | AttemptError::Log(_) => Self::Absent,
            AttemptError::Unresolved(_) => Self::Indefinite,
            AttemptError::MayHold(_) => Self::MayHold,
        }
    }
}

impl RefusalKind {
    fn of(detail: Option<public::Detail>) -> Self {
        match detail {
            Some(public::FLUSH_PRESSURE | public::LOG_FULL) => Self::LogPressure,
            _ => Self::Other,
        }
    }
}

/// What the caller of a failed write hears.
fn told_as(effect: OutcomeEffect, anomaly: Anomaly) -> Anomaly {
    match effect {
        OutcomeEffect::NotApplied => anomaly,
        OutcomeEffect::MayHaveApplied => interrupted(anomaly),
    }
}

impl Writes<'_> {
    pub(in crate::pipeline) fn begin_write_recovery(&mut self, error: AttemptError) -> Anomaly {
        let failure_kind = AttemptFailureKind::of(&error);
        let log_refusal = error.log_refusal_step().copied();
        let anomaly = error.into_anomaly();
        if matches!(log_refusal, Some(StorageRefusal::IntegrityFault)) {
            return told_as(failure_kind.write_state().effect(), self.log_corrupted(anomaly));
        }
        self.withdraw_ended(log_refusal);
        let disposition = failure_kind.disposition(RefusalKind::of(anomaly.code.detail), self.reset_context());
        if disposition.note_flush_pressure { self.note_flush_pressure(); }
        self.reset_or_recover(disposition.kind == RecoveryDispositionKind::LocalReset, &anomaly);
        told_as(disposition.write.effect(), anomaly)
    }

    /// Withdraws the writer where `refused` says that another one took the log.
    fn withdraw_ended(&mut self, refused: Option<StorageRefusal>) {
        if refused.is_some_and(ends_writer) { self.withdraw_writer(); }
    }

    /// Resets the seated writer in place where that is enough, and else lets it recover from the log.
    fn reset_or_recover(&mut self, local_reset: bool, anomaly: &Anomaly) {
        if self.database.seat.phase.writer().is_none() { return; }
        let resumed = self.resume_in_place(local_reset, anomaly);
        if resumed.is_none() {
            self.database.seat.phase.recover();
            self.database.note_recovery_began(Some(anomaly));
        }
        self.discard_carried_above(resumed);
    }

    /// The log contradicts its own evidence. No retry repairs that, so the writer is withdrawn for good, its status keeps the
    /// fault, and an operator is told.
    fn log_corrupted(&mut self, fault: Anomaly) -> Anomaly {
        let database = self.database.options.database;
        self.database.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::LOG_CORRUPTED_TOTAL, fault.code.name,
            format!("{}. The log of this database contradicts its own evidence, so its writer is withdrawn and does not come back by \
                itself. The outcome of the last writes is unknown. Keep the head of the database, its objects and the disks of its \
                keepers as they are, and do not declare a loss", fault.code.name),
        ).with_database(database.to_string()));
        self.database.recovery_watch.over();
        self.database.space_watch.over();
        self.database.fail_regressed(fault)
    }

    /// What the seat and the prefix say of a reset without a recovery.
    fn reset_context(&self) -> LocalResetContext {
        let seat = self.database.db_log.seat();
        let prefix = self.database.seat.phase.prefix();
        let serving_at_prefix = prefix.zip(self.database.seat.phase.serving()).zip(seat).is_some_and(|((state, writer), seat)| {
            step::serves_at_prefix(writer.acknowledged.0, state.head.0, seat.generation().epoch().0, state.epoch.0)
        });
        LocalResetContext {
            has_prefix: prefix.is_some(),
            has_seat: seat.is_some(),
            closed: seat.is_some_and(|seat| seat.closed()),
            in_doubt: seat.is_some_and(|seat| seat.in_doubt()),
            serving_at_prefix,
        }
    }

    /// Withdraws what the writer decided. Where it `resets` without a recovery, it goes on right after what it acknowledged,
    /// which is returned.
    fn resume_in_place(&mut self, resets: bool, refusal: &Anomaly) -> Option<Lsn> {
        let stream = resets.then(|| self.database.seat.phase.prefix().map(|state| state.stream)).flatten();
        let database = self.database.options.database;
        let writer = self.database.seat.phase.writer_mut()?;
        tracing::debug!(%database, epoch = ?writer.writer_epoch.epoch, refusal = %refusal.code.name,
            "Recovering the log writer after an interrupted write");
        writer.pipeline.withdraw();
        let stream = stream?;
        let (decided, next_lsn) = resume_position(stream, writer.acknowledged, Version(writer.pipeline.decided_through())).ok()?;
        writer.sequencer.resume(decided);
        writer.next = next_lsn;
        Some(writer.acknowledged)
    }

    fn discard_carried_above(&self, resumed: Option<Lsn>) {
        if let Some(acknowledged) = resumed && let Some(seat) = self.database.db_log.seat() {
            seat.witnessed.discard_carried_above(acknowledged);
        }
    }

    /// A durable record's evidence is unfinished. The writer decides and flushes nothing until recovery finishes it.
    pub(in crate::pipeline) fn recover_unsettled(&mut self) {
        if let Some(writer) = self.database.seat.phase.writer_mut() { writer.pipeline.withdraw(); }
        self.database.seat.phase.recover();
        self.database.note_recovery_began(None);
    }

    /// Recovers a writer that a failed write left recovering. The failed write keeps its own error. A recovery that
    /// does not finish leaves the writer recovering, or withdraws it, so background recovery and the next write retry it.
    pub(in crate::pipeline) async fn recover_after_failure(&mut self) {
        if let Err(error) = self.recover_writer().await {
            tracing::warn!(database = %self.database.options.database, code = error.code.name,
                "Writer recovery after a failed write did not finish");
        }
    }

    /// Recovers a writer that a failed write left recovering.
    pub(in crate::pipeline) async fn recover_writer(&mut self) -> Result<()> {
        let Some(epoch) = self.database.recovering_epoch() else { return Ok(()) };
        let watcher = self.database.recovery_watcher();
        watcher.runs(epoch);
        let recovered = self.recover_prefix().await;
        watcher.ended(epoch, &recovered, self.database.seat.phase.recovering());
        recovered
    }

    async fn recover_prefix(&mut self) -> Result<()> {
        Box::pin(async move {
            let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
            let (writer_epoch, acknowledged) = (writer.writer_epoch, writer.acknowledged);
            self.database.require_locally_clear()?;
            let seat = Arc::clone(self.database.db_log.seat().ok_or_else(no_writer)?);
            let landed = self.settle_claims(&seat).await?;
            // Nothing is in flight now, so the writer can go over to the generation of a roll.
            seat.adopt_generation();
            self.require_current(&seat).await?;
            // The log named this writer, and nobody else can append below its tip.
            let tip = self.database.db_log.tip().await?;
            let kept = Tip::read(self.database.db_log.database_id(), writer_epoch.epoch, tip.0)
                .recovers(acknowledged.0, landed.map(|last| last.0));
            let kept = match kept {
                Ok(kept) => kept,
                Err(protected) => {
                    let lost = rtdb_log::errors::tip_regressed(tip, Lsn(protected));
                    return Err(self.database.fail_regressed(lost));
                }
            };
            self.restore_prefix(writer_epoch, tip).await?;
            self.require_current(&seat).await?;
            self.serve_recovered(writer_epoch, &seat, kept).await
        }).await
    }

    /// Learns what became of every append whose outcome is unknown, and answers the last position that one of them landed at.
    async fn settle_claims(&mut self, seat: &LogSeat) -> Result<Option<Lsn>> {
        match seat.settle().await {
            Ok(landed) => Ok(landed),
            Err(Unsettled::Pending(why)) => Err(why),
            Err(Unsettled::Never(why)) => {
                // The next owner finds the write by its receipt.
                tracing::warn!(database = %self.database.options.database, code = %why.code.name,
                    "The writer withdrew with an append whose outcome it cannot learn");
                self.withdraw_writer();
                Err(no_writer())
            }
            Err(Unsettled::Corrupted(fault)) => Err(self.log_corrupted(fault)),
        }
    }

    /// Withdraws the writer where the log names another one.
    async fn require_current(&mut self, seat: &LogSeat) -> Result<()> {
        match seat.require_current().await {
            Ok(()) => Ok(()),
            Err(refused) if ends_writer(refused) => {
                self.withdraw_writer();
                Err(no_writer())
            }
            Err(StorageRefusal::IntegrityFault) => Err(self.log_corrupted(StorageRefusal::IntegrityFault.anomaly())),
            Err(refused) => Err(refused.anomaly()),
        }
    }

    /// Replays the prefix up to the kept head and finishes what an earlier writer left open there.
    async fn restore_prefix(&mut self, writer_epoch: AppendAuthority, head: Lsn) -> Result<()> {
        self.database.catch_up(head).await?;
        self.database.require_authority(writer_epoch)?;
        self.database.settle_last_restore(writer_epoch).await?;
        self.database.open_automatic_expiry().await?;
        self.database.bound_reclaim.restart();
        self.database.bound_seed.restart();
        Ok(())
    }

    /// Serves the replayed prefix, where `kept` covers it.
    async fn serve_recovered(&mut self, writer_epoch: AppendAuthority, seat: &LogSeat, kept: cursor::Kept) -> Result<()> {
        let state = self.database.seat.phase.prefix().ok_or_else(no_writer)?;
        let Some(serving) = state.replayed().and_then(|replayed| kept.serving(replayed)) else {
            self.withdraw_writer();
            return Err(no_writer());
        };
        let (stream, head) = (state.stream, Lsn(serving.head()));
        if let Some(gate) = self.database.seat.phase.writer().and_then(|writer| writer.hold_gate.as_ref()) {
            gate.settle_recovered(head).await?;
        }
        let state = self.database.require_prefix()?;
        seat.witnessed.resume(state.witnessed, state.witnessed_bound());
        self.database.resume_root_observations().await?;
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        // catch_up already folded every frame. The successor's pipeline starts from the prefix at its serving head.
        let pipeline = self.database.write_view().successor_pipeline(&serving)?;
        let (decided, next_lsn) = resume_position(stream, head, Version(pipeline.decided_through()))?;
        self.database.require_live_append(writer_epoch)?;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        writer.pipeline = pipeline;
        writer.acknowledged = head;
        writer.sequencer.resume(decided);
        writer.next = next_lsn;
        self.database.seat.phase.serve(serving)
    }
}

impl WriteView<'_> {
    /// The successor's pipeline, captured from the replayed prefix only at the serving head
    /// ([`cursor::Serving::captures`]): its durable state begins exactly at the prefix the serving check admitted, and
    /// later publications only move it forward.
    fn successor_pipeline(&self, serving: &cursor::Serving) -> Result<SpeculativeHead> {
        let state = self.database.require_prefix()?;
        if !serving.captures(state.head.0) {
            return Err(order_error("A successor's pipeline starts at the prefix of its serving head"));
        }
        self.pipeline_from(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::ending::WriteState;

    #[test]
    fn recovery_follows_both_the_log_and_decisions_in_the_aligned_stream() {
        let birth = FrameCoordinates::aligned_at(Lsn(0), Version(40)).unwrap();
        assert_eq!(resume_position(birth, Lsn(5), Version(44)).unwrap(), (Version(45), Lsn(6)));
        assert_eq!(resume_position(birth, Lsn(5), Version(47)).unwrap(), (Version(47), Lsn(8)));
        assert!(resume_position(birth, Lsn(5), Version(u64::MAX)).is_err());
        assert!(resume_position(birth, Lsn(u64::MAX - 40), Version(0)).is_err());
        assert!(resume_position(FrameCoordinates::aligned(-1), Lsn(5), Version(0)).is_err());
        assert!(resume_position(FrameCoordinates { ordinal: 1, ..birth }, Lsn(5), Version(0)).is_err());
        let stream = FrameCoordinates::aligned(20);
        assert_eq!(resume_position(stream, Lsn(7), Version(25)).unwrap(), (Version(27), Lsn(8)));
        assert_eq!(resume_position(stream, Lsn(7), Version(29)).unwrap(), (Version(29), Lsn(10)));
        assert!(resume_position(stream, Lsn(u64::MAX), Version(29)).is_err());
        assert!(resume_position(FrameCoordinates::default(), Lsn(7), Version(u64::MAX)).is_err());
    }

    #[tokio::test]
    async fn a_claim_takes_no_opening_and_no_replay_of_another_database() {
        use crate::test_support::{Cell, DATABASE, SIBLING};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        cell.create(SIBLING).await;
        let writer = cell.writer(DATABASE, 1).await;
        let other = cell.writer(SIBLING, 1).await;
        let epoch = writer.authority().unwrap().epoch;
        let (own, foreign) = (DatabaseId::from_uuid(DATABASE), DatabaseId::from_uuid(SIBLING));
        let head = writer.state().head.0;
        assert_eq!((other.state().head.0, other.authority().unwrap().epoch), (head, epoch), "only the database differs");
        let kept = |database| cursor::Tip::read(database, epoch, head).opens(head).unwrap();

        assert!(kept(foreign).serving(writer.state().replayed().unwrap()).is_none());
        assert!(kept(own).serving(other.state().replayed().unwrap()).is_none());
        let serving = kept(own).serving(writer.state().replayed().unwrap()).unwrap();
        assert!(serving.starts(own, epoch, head, head));
        assert!(!serving.starts(foreign, epoch, head, head));
        assert!(!serving.starts(own, WriterEpoch(epoch.0 + 1), head, head));
        assert!(!serving.starts(own, epoch, head, head + 1), "the writer acknowledged past the replay");
    }

    #[test]
    fn recovery_distinguishes_an_exhausted_log_from_an_unmapped_version() {
        let home = FrameCoordinates::default();
        let shifted = FrameCoordinates::aligned(40);
        let limit = u64::MAX;
        for (stream, head, reserve, expected) in [
            (home, limit, 0, rtdb_log::errors::LOG_EXHAUSTED),
            (home, 0, limit, rtdb_log::errors::LOG_EXHAUSTED),
            (shifted, limit, limit, rtdb_frame_evidence::errors::VERSION_UNMAPPED),
            (shifted, limit - 40, 0, rtdb_frame_evidence::errors::VERSION_UNMAPPED),
            (shifted, 0, limit, rtdb_frame_evidence::errors::VERSION_UNMAPPED),
            (FrameCoordinates::aligned(-1), limit, limit, rtdb_frame_evidence::errors::SHARD_FRAME_UNSUPPORTED),
        ] {
            assert_eq!(resume_position(stream, Lsn(head), Version(reserve)).unwrap_err().code, expected);
        }
        for head in [0, limit - 41] {
            assert_eq!(resume_position(shifted, Lsn(head), Version(limit - 1)).unwrap(),
                (Version(limit - 1), Lsn(limit - 40)));
        }
    }

    #[test]
    fn restart_after_a_nonempty_boundary_resumes_beyond_every_control() {
        for (opening, publication, cut) in [(3, 11, 13), (11, 15, 17)] {
            let stream = FrameCoordinates::aligned_at(Lsn(opening), Version(opening + 40)).unwrap();
            assert_eq!(
                resume_position(stream, Lsn(cut), Version(publication + 40)).unwrap(),
                (Version(cut + 40), Lsn(cut + 1)),
            );
            assert_eq!(
                resume_position(stream, Lsn(cut), Version(cut + 41)).unwrap(),
                (Version(cut + 41), Lsn(cut + 2)),
            );
        }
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
            &request, TransactionOrder::Local, &VerifiedClaims::default(), None, rtdb_tx_contract::premises::FreshPremises::NONE,
        ).await.unwrap();
        let Planned::Append(write) = planned else { panic!("expected a fresh decision") };
        let position = write.version;
        let window = std::time::Duration::from_secs(3600);
        let mut control = db.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let section = rtdb_fold_persisted::sections::HistoryWindow { micros: window.as_micros() as u64 };
        control.entry.sections = rtdb_history::Entry::new(vec![
            rtdb_storage_encoding::schema::Framed::encode(&section).unwrap(),
        ]).unwrap();
        let head = control.at;
        let version = control.version;
        let mut authority = db.write_view().append_authority(epoch.epoch).unwrap();
        assert!(authority.append(vec![write, control]).await.is_ok());
        assert!(db.state().head < head);
        assert!(db.settled_prefix().is_err());
        let _ = db.writes().begin_write_recovery(AttemptError::Unresolved(missing_receipt()));
        assert!(db.seat.phase.recovering());
        assert!(db.flush_read().settled_for_flush(epoch).is_err());
        db.writes().recover_writer().await.unwrap();
        assert_eq!(db.settled_prefix().unwrap().state.head, head);

        let writer = db.seat.phase.serving().unwrap();
        assert_eq!(writer.acknowledged, head);
        assert_eq!(writer.sequencer.last(), version);
        assert_eq!(writer.next, head.next().unwrap());
        assert_eq!(writer.pipeline.durable().head().applied_version(), version);
        assert_eq!(writer.pipeline.meta().history_window(), window);
        let replay = db.apply_transaction(&request).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), position.0);
        let resumed = db.seat.phase.serving().unwrap();
        assert_eq!(resumed.acknowledged, head);
        assert_eq!(resumed.next, head.next().unwrap());
        assert_eq!(resumed.sequencer.last(), version);
        let after = db.apply_transaction(&put(2, 2, "after")).await.unwrap();
        assert_eq!(after.basis.position(), version.0 + 1);
    }

    #[test]
    fn only_a_definite_log_refusal_is_absent_and_never_may_hold() {
        for error in [
            StorageRefusal::Transient,
            StorageRefusal::Changed,
            StorageRefusal::Fenced,
            StorageRefusal::Gone,
        ] {
            assert_eq!(AttemptFailureKind::of(&AttemptError::Log(error)), AttemptFailureKind::Absent);
            assert_eq!(AttemptFailureKind::of(&AttemptError::MayHold(error)), AttemptFailureKind::MayHold);
        }
    }

    /// Paired histories: a batch every member refused `Fenced` holds nothing, while a batch whose first group committed
    /// before its second was refused `Fenced` may hold the first. The same log error is definite only in the first.
    #[test]
    fn a_refusal_after_part_of_the_batch_may_have_landed_is_never_definite() {
        let refusals = [
            StorageRefusal::Fenced,
            StorageRefusal::Transient,
            StorageRefusal::Changed,
            StorageRefusal::Invalid,
            StorageRefusal::Unauthorized,
            StorageRefusal::NotFound,
            StorageRefusal::OutOfOrder { next: Lsn(2) },
            StorageRefusal::PastEnd { end: Lsn(1) },
            StorageRefusal::EndMismatch { actual: Lsn(1) },
            StorageRefusal::TooLarge { max: 1024 },
            StorageRefusal::StillNeeded { through: Lsn(1) },
            StorageRefusal::AlreadyExists,
            StorageRefusal::Unsupported,
            StorageRefusal::Gone,
            StorageRefusal::IntegrityFault,
        ];
        for refusal in refusals {
            let unsent = AttemptFailureKind::of(&AttemptError::Log(refusal));
            let held = AttemptFailureKind::of(&AttemptError::MayHold(refusal));
            assert_eq!(held, AttemptFailureKind::MayHold, "{refusal:?}");
            assert!(!held.is_definite(), "{refusal:?}");
            let ctx = LocalResetContext {
                has_prefix: true, has_seat: true, closed: true, in_doubt: false, serving_at_prefix: true,
            };
            let kind = refusal.anomaly().code.detail;
            let disposition = held.disposition(RefusalKind::of(kind), ctx);
            assert_eq!(disposition.write, WriteState::MaybeHeld, "{refusal:?} after a committed group is answered as unknown");
            assert_eq!(disposition.kind, RecoveryDispositionKind::Recover, "{refusal:?} never resets locally");
            assert!(unsent.is_definite(), "{refusal:?} with nothing held stays definite");
        }
        let anomaly = || super::super::order_error("The group was not prepared");
        assert!(AttemptFailureKind::of(&AttemptError::Local(anomaly())).is_definite(), "nothing was sent");
        let failures = [
            AttemptError::BeforeAppend(anomaly()),
            AttemptError::Local(anomaly()),
            AttemptError::Unresolved(anomaly()),
            AttemptError::Log(StorageRefusal::Transient),
            AttemptError::MayHold(StorageRefusal::Transient),
        ];
        for failure in failures {
            let named = format!("{failure:?}");
            assert_eq!(AttemptFailureKind::of(&failure.unresolved()).write_state(), WriteState::MaybeHeld, "{named}");
        }
    }

    #[tokio::test]
    async fn a_fenced_group_behind_a_committed_one_answers_the_outcome_unknown() {
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let refused = db.writes().begin_write_recovery(AttemptError::Log(StorageRefusal::Fenced));
        assert_eq!(refused.code, rtdb_log::errors::WRITER_FENCED, "every member refused: nothing landed");
        assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);

        let held = db.writes().begin_write_recovery(AttemptError::MayHold(StorageRefusal::Fenced));
        assert_eq!(held.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
        assert_eq!(held.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
        assert_eq!(held.retry(), rtdb_value::error::Retry::ResolveFirst);
        assert_eq!(held.context["cause"], rtdb_log::errors::WRITER_FENCED.name);
    }

    #[test]
    fn an_unsent_batch_needs_seat_and_prefix_evidence_to_reset_locally() {
        let ctx = LocalResetContext::default();
        assert!(!ctx.has_prefix && !ctx.has_seat && !ctx.serving_at_prefix);
        assert!(!ctx.closed && !ctx.in_doubt);
        let unsent = AttemptFailureKind::Unsent;
        assert_eq!(unsent.disposition(RefusalKind::Other, ctx).kind, RecoveryDispositionKind::Recover);
        let serving = LocalResetContext { has_prefix: true, has_seat: true, serving_at_prefix: true, ..ctx };
        assert!(unsent.resets_locally(serving));
    }

    #[test]
    fn failure_disposition_exhaustive_matrix_matches_contract() {
        let failures = [
            AttemptFailureKind::Unsent,
            AttemptFailureKind::Absent,
            AttemptFailureKind::Indefinite,
            AttemptFailureKind::MayHold,
        ];
        let kinds = [
            Some(public::QUARANTINED),
            Some(public::FLUSH_PRESSURE),
            Some(public::LOG_FULL),
            None,
        ];

        for failure in failures {
            for anomaly_kind in &kinds {
                for bits in 0u8..32 {
                    let ctx = LocalResetContext {
                        has_prefix: (bits & 1) != 0,
                        has_seat: (bits & 2) != 0,
                        closed: (bits & 4) != 0,
                        in_doubt: (bits & 8) != 0,
                        serving_at_prefix: (bits & 16) != 0,
                    };
                    let d = failure.disposition(RefusalKind::of(*anomaly_kind), ctx);

                    // Flush pressure notification.
                    let expected_pressure = matches!(anomaly_kind, Some(public::FLUSH_PRESSURE | public::LOG_FULL));
                    assert_eq!(d.note_flush_pressure, expected_pressure);

                    // Local reset eligibility.
                    let expected_local_reset = matches!(failure, AttemptFailureKind::Unsent)
                        && ctx.has_prefix && ctx.has_seat && !ctx.closed && !ctx.in_doubt && ctx.serving_at_prefix;
                    assert_eq!(d.kind, if expected_local_reset { RecoveryDispositionKind::LocalReset } else { RecoveryDispositionKind::Recover });

                    // A batch the log may hold is never told as refused, whatever refusal the error names.
                    let held = matches!(failure, AttemptFailureKind::Indefinite | AttemptFailureKind::MayHold);
                    assert_eq!(d.write, if held { WriteState::MaybeHeld } else { WriteState::NotSent });
                }
            }
        }
    }

    #[tokio::test]
    async fn rejected_append_preserves_pending_witness_and_recovers_previously_unknown_committed_entry() {
        use crate::pipeline::test_support::region::Region;
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let region = Region::new();
        let mut db = cell.logs.regional_writer(DATABASE, 1, &region, None).await.unwrap();

        // First transaction commits at `seed_lsn`, then a fresh witness sample leaves unfolded pending witness W0 (through = seed_lsn).
        let seed = db.apply_transaction(&put(1, 1, "seed")).await.unwrap();
        let seed_lsn = db.seat.phase.serving().unwrap().acknowledged;
        let seed_pos = seed.basis.position();
        db.db_log.seat().unwrap().witnessed.observe(seed_lsn, rtdb_domain::time::TimeWindow::from_bound(20, 0).unwrap());
        assert!(db.db_log.seat().unwrap().witnessed.pending_lower().is_some());

        // Second transaction carries W0 onto `seed_lsn + 1`, commits on keepers, but the region withholds the outcome.
        region.refuse(Some(rtdb_domain::write_fence::WriteRefusal::Unwitnessed));
        region.withhold_next_answer();
        let unknown_req = put(2, 2, "unknown-committed");
        let err = db.apply_transaction(&unknown_req).await.unwrap_err();
        assert_eq!(err.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
        let seat = db.db_log.seat().unwrap();
        assert!(seat.in_doubt());
        assert!(seat.witnessed.pending_lower().is_some(), "withheld outcome must not clear carried pending witness W0");
        assert!(db.seat.phase.recovering());

        // Authoritative recovery settles the withheld claim, replays `seed_lsn + 1`, confirms W0 was folded inside it, and clears W0.
        region.refuse(None);
        db.writes().recover_writer().await.unwrap();
        let writer = db.seat.phase.serving().unwrap();
        assert_eq!(writer.acknowledged, Lsn(seed_lsn.0 + 1));
        assert!(db.db_log.seat().unwrap().witnessed.pending_lower().is_none());

        let replay = db.apply_transaction(&unknown_req).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), seed_pos + 1);

        let after = db.apply_transaction(&put(3, 3, "after")).await.unwrap();
        assert_eq!(after.basis.position(), seed_pos + 2);
    }

    #[tokio::test]
    async fn a_recovery_that_is_refused_for_good_is_told_and_shown_until_it_finishes() {
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        db.apply_transaction(&put(1, 1, "seed")).await.unwrap();
        let told = db.writes().begin_write_recovery(AttemptError::Unresolved(
            Anomaly::from_code(rtdb_log::errors::CUT_EVIDENCE, "a frame that does not verify")));
        assert_eq!(told.effect(), OutcomeEffect::MayHaveApplied, "the caller of a durable group hears that its outcome is unknown");

        let refused = Err(Anomaly::from_code(rtdb_log::errors::CUT_EVIDENCE, "a frame that does not verify"));
        let epoch = db.recovering_epoch().unwrap();
        for _ in 0..2 { db.recovery_watcher().ended(epoch, &refused, true); }
        let incidents = cell.incidents.take();
        let [incident] = incidents.as_slice() else { panic!("one incident, not one for each attempt: {incidents:?}") };
        assert_eq!((incident.kind, incident.database.clone()), (crate::incidents::RECOVERY_REFUSED_TOTAL, Some(DATABASE.to_string())));
        assert!(incident.detail.starts_with(rtdb_log::errors::CUT_EVIDENCE.name));
        assert!(!incident.detail.contains("does not verify"), "the text of a refusal stays out");
        assert_eq!(db.recovery_watch.told().unwrap().code, rtdb_log::errors::CUT_EVIDENCE);

        // A write hears that reason. Its caller would look for a writer elsewhere otherwise, and there is none.
        let stopped = || db.recovery_watch.told();
        let heard = told_why(no_writer(), stopped(), None);
        assert_eq!((heard.code.clone(), heard.effect()), (crate::errors::WRITES_STOPPED, OutcomeEffect::NotApplied));
        assert_eq!(heard.context.get("cause").and_then(|cause| cause.as_str()), Some(rtdb_log::errors::CUT_EVIDENCE.name));
        assert_eq!(told_why(no_writer().with_prior_use_unknown(), stopped(), None).effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(told_why(no_writer(), None, None).code, rtdb_log::errors::NO_WRITER);
        let conflict = Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "moved");
        assert_eq!(told_why(conflict.clone(), stopped(), None), conflict);

        db.writes().recover_writer().await.unwrap();
        assert!(db.recovery_watch.told().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_that_hangs_while_it_recovers_is_told_after_a_minute_and_again() {
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let (status, watcher) = (db.recovery_watch.clone(), db.recovery_watcher());
        let told = || cell.incidents.count(crate::incidents::RECOVERY_REFUSED_TOTAL);
        let hangs = |seconds| tokio::time::timeout(std::time::Duration::from_secs(seconds), watcher.beside(std::future::pending::<()>()));

        assert!(hangs(300).await.is_err());
        assert_eq!(told(), 0, "a writer that serves is not judged");
        let recovers = async { db.writes().recover_unsettled(); std::future::pending::<()>().await };
        assert!(tokio::time::timeout(std::time::Duration::from_secs(50), watcher.beside(recovers)).await.is_err());
        assert_eq!(told(), 0);
        assert!(status.told().is_none());
        assert!(hangs(20).await.is_err());
        assert_eq!(told(), 1, "a minute after the recovery began, whatever hangs");
        assert_eq!(status.told().unwrap().code, crate::errors::RECOVERY_UNANSWERED);
        assert!(hangs(60).await.is_err());
        assert_eq!(told(), 2);
        db.writes().recover_writer().await.unwrap();
        assert!(status.told().is_none());
        assert!(hangs(30).await.is_err());
        db.writes().recover_unsettled();
        assert_eq!(told(), 2, "told ten seconds before the recovery");
        assert!(hangs(30).await.is_err());
        assert_eq!(told(), 3, "the writer failed again before it had worked for a minute");
        db.writes().recover_writer().await.unwrap();
        assert!(hangs(300).await.is_err());
        db.writes().recover_unsettled();
        assert!(hangs(50).await.is_err());
        assert_eq!(told(), 3, "a failure after five minutes of work is a new one");
    }

    #[tokio::test]
    async fn fenced_recovery_preserves_pending_witness_when_carrying_append_did_not_commit_and_folds_on_retry() {
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;

        let seed = db.apply_transaction(&put(1, 1, "seed")).await.unwrap();
        let seed_lsn = db.seat.phase.serving().unwrap().acknowledged;
        let seed_pos = seed.basis.position();
        db.db_log.seat().unwrap().witnessed.observe(seed_lsn, rtdb_domain::time::TimeWindow::from_bound(20, 0).unwrap());
        assert!(db.db_log.seat().unwrap().witnessed.pending_lower().is_some());

        let epoch = db.authority().unwrap();
        let req2 = put(2, 2, "never-landed");
        let Planned::Append(write2) = db.writes().decide_one(
            &req2, TransactionOrder::Local, &VerifiedClaims::default(), None, rtdb_tx_contract::premises::FreshPremises::NONE,
        ).await.unwrap() else { panic!("expected fresh decision") };
        let mut authority = db.write_view().append_authority(epoch.epoch).unwrap();
        let _prepared = authority.prepare(vec![write2]).await.unwrap_or_else(|_| panic!("prepare append"));
        // Prepared carried W0 onto `seed_lsn + 1`, but that entry never committed.
        let _ = db.writes().begin_write_recovery(AttemptError::MayHold(StorageRefusal::Transient));
        assert!(db.seat.phase.recovering());

        // Recovery finds head == acknowledged == seed_lsn: W0 was NOT folded and must remain pending.
        db.writes().recover_writer().await.unwrap();
        let writer = db.seat.phase.serving().unwrap();
        assert_eq!(writer.acknowledged, seed_lsn);
        assert!(db.db_log.seat().unwrap().witnessed.pending_lower().is_some());

        // Retry commits at `seed_lsn + 1` and folds preserved W0 into that entry.
        let retried = db.apply_transaction(&req2).await.unwrap();
        assert!(!retried.replayed);
        assert_eq!(retried.basis.position(), seed_pos + 1);
        let retried_lsn = db.seat.phase.serving().unwrap().acknowledged;
        assert_eq!(retried_lsn, Lsn(seed_lsn.0 + 1));
        let frame = cell.logs.frame(DATABASE, retried_lsn).await.unwrap().expect("retried frame");
        let decoded = rtdb_tx::log_entry::decode(db.db_log.codec(), retried_lsn, &frame, rtdb_tx::record_codec::OpeningPurpose::OrderedReplay).await.unwrap().unwrap();
        let confirmed: std::collections::BTreeSet<_> = decoded.entry.witnessed.iter().map(|w| w.through).collect();
        assert_eq!(confirmed, std::collections::BTreeSet::from([seed_lsn]));
    }

    #[tokio::test]
    async fn history_a_takeover_settles_withheld_group_across_same_node_return_and_park() {
        use crate::pipeline::test_support::region::Region;
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        async fn decide(db: &mut WriterCore, requests: &[GuardedWrite]) -> Vec<Append> {
            let mut writes = Vec::new();
            for request in requests {
                let Planned::Append(mut write) = db.writes().decide_one(
                    request, TransactionOrder::Local, &VerifiedClaims::default(), None,
                    rtdb_tx_contract::premises::FreshPremises::NONE,
                ).await.unwrap() else { panic!("expected a fresh decision") };
                write.materialize_entry().unwrap();
                writes.push(write);
            }
            writes
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let region = Region::new();
        let mut db_a = cell.logs.regional_writer(DATABASE, 1, &region, None).await.unwrap();
        let epoch_a = db_a.authority().unwrap();

        let first = [put(1, 1, "one"), put(2, 2, "two"), put(3, 3, "three")];
        let second = [put(4, 4, "four"), put(5, 5, "five"), put(6, 6, "six")];
        let writes = decide(&mut db_a, &first).await;
        let receipts = db_a.writes().commit_group(epoch_a, writes).await.unwrap().receipts();
        let two = receipts[1].basis.position();

        // Group 2 commits to the log, but its outcome is withheld from writer A.
        let writes = decide(&mut db_a, &second).await;
        region.withhold_next_answer();
        let err = db_a.writes().commit_group(epoch_a, writes).await.unwrap_err();
        assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
        assert!(db_a.db_log.seat().unwrap().in_doubt());
        assert!(db_a.seat.phase.recovering());

        // Node 2 takes over, replays group 2, and supersedes writer A.
        let mut db_b = cell.writer(DATABASE, 2).await;
        let epoch_b = db_b.authority().unwrap();
        assert!(epoch_b.epoch.0 > epoch_a.epoch.0);
        assert!(db_a.writes().recover_writer().await.is_err());
        assert_eq!(db_b.writes().tx_status(&first[1].key).await.unwrap().basis.position(), two);
        assert_eq!(crate::pipeline::tests::visible_docs(&db_b).await, 6);

        let mut five_position = None;
        for index in [0, 2, 1] {
            let request = &second[index];
            let status = db_b.writes().tx_status(&request.key).await.unwrap();
            let before = db_b.state().head;
            let receipt = db_b.apply_transaction(request).await.unwrap();
            assert!(receipt.replayed);
            assert_eq!(receipt.basis, status.basis);
            assert_eq!(receipt.basis.position(), two + 2 + index as u64);
            assert_eq!(db_b.state().head, before);
            if index == 1 { five_position = Some(receipt.basis.position()); }
        }
        let five_position = five_position.unwrap();
        let conflict = db_b.apply_transaction(&put(5, 5, "changed")).await.unwrap_err();
        assert_eq!(conflict.code.name, "rtdb/idempotency-key");
        db_b.flush_writer().flush().await.unwrap();

        let mut reader = cell.reader(DATABASE).await;
        assert_eq!(reader.writes().tx_status(&second[1].key).await.unwrap().basis.position(), five_position);
        let mut returned = cell.writer(DATABASE, 1).await;
        assert!(returned.authority().unwrap().epoch.0 > epoch_b.epoch.0);
        let replay = returned.apply_transaction(&second[1]).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), five_position);
        assert_eq!(crate::pipeline::tests::visible_docs(&returned).await, 6);
        returned.seat_lifecycle().park_cold().await.unwrap();

        let mut cold = cell.writer(DATABASE, 2).await;
        let after_park = cold.apply_transaction(&second[1]).await.unwrap();
        assert!(after_park.replayed);
        assert_eq!(after_park.basis, replay.basis);
        assert_eq!(crate::pipeline::tests::visible_docs(&cold).await, 6);
    }

    #[tokio::test]
    async fn history_a_explicit_declared_loss_surfaces_ended_loss_without_fabricating_history() {
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let _durable_receipt = db.apply_transaction(&put(1, 1, "durable-prefix")).await.unwrap();
        let (durable_at, _) = db.forks().retained_root(None).await.unwrap();
        let _uncheckpointed = db.apply_transaction(&put(2, 2, "above-durable")).await.unwrap();

        let successor = Uuid::from_u128(0xdead_beef);
        let lost = cell.logs.declare_loss(DATABASE, successor).await.unwrap();
        assert_eq!(lost.database(), DATABASE);
        assert!(lost.end().0 > durable_at);
        assert_eq!(lost.successor(), successor);

        // Opening a writer on the declared-loss database fails explicitly (`Gone` -> `REFUSED_NOT_FOUND`) rather than fabricating history.
        let reopen_err = cell.logs.writer(DATABASE, 2).await.err().expect("lost database cannot reopen");
        assert_eq!(reopen_err.code, rtdb_log::errors::REFUSED_NOT_FOUND, "{reopen_err:?}");
    }
}
