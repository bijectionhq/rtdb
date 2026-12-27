//! Settles interrupted appends and restores the writer from its fenced durable prefix.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answers;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lasting;
pub(in crate::pipeline) mod space;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod machine;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_w36_step;
pub(in crate::pipeline) use cursor::Serving;

use logkeeper_contract::{BatchSeal, Refusal, Unknown, UnknownCause, WriteError};
use rtdb_log::{ends::SettledEnd, seat::RecoveryError, segment_log::SeatedLog};

use super::*;
use super::super::quarantine::WriterEquivocation;
use super::super::seat::RecoveryCause;
use answers::{AfterAppend, Refused, Settled};
use failure::{AttemptFailureKind, LocalResetContext, RecoveryDispositionKind, RefusalKind};
use lasting::{Attempt, Failing};
use rtdb_value::outcome::OutcomeEffect;
use machine::{RollOutcome, SeatRecoveryMachine, SeatRecoveryStep, StandFlags, StepOutcome};
use recovery_step::{self as step, Advice, Hears};
use recovery_w36_step::{AfterSettlement, LogRefusal};

/// The two seals of a refusal that shows two histories, or the refusal as it was.
fn equivocation(error: WriteError) -> std::result::Result<(Option<BatchSeal>, BatchSeal), WriteError> {
    match error {
        WriteError::Definite(Refusal::Equivocated { held, sent })
        | WriteError::Unknown(Unknown { cause: UnknownCause::Equivocated { held, sent } }) => Ok((held.map(|held| *held), *sent)),
        error => Err(error),
    }
}

impl Refused {
    fn of(error: &WriteError) -> Self {
        match error {
            WriteError::Unknown(_) => Self::Unknown,
            WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Fenced) => Self::Taken,
            error if rtdb_log::refusal::refused_by_quarantine(error) => Self::Quarantined,
            WriteError::Definite(_) => Self::Other,
        }
    }
}

/// A durable decision can reserve a slot beyond the last log frame.
pub(super) fn resume_position(stream: FrameCoordinates, head: Lsn, through: Version) -> Result<(Version, Lsn)> {
    let stream = stream.require_aligned()?;
    let current = stream.version(head)?;
    let (decided, next) = cursor::after(head.0, current.0, through.0)
        .ok_or_else(rtdb_log::segment_log::log_exhausted)?;
    stream.version(Lsn(next))?;
    Ok((Version(decided), Lsn(next)))
}

/// The opening of a seat from `image`, whose oldest kept segment is `oldest`. A segment that woke from a parked or lost head
/// must name `image` itself in its genesis, and the image's basis must verify: Logkeeper's recovery theorem starts at a
/// sealed segment and says nothing below a wake. The loss that bore a database is checked against its predecessor's `End`
/// before the seal (`rtdb_log::seat::Seat::seal_hot`).
pub(in crate::pipeline) fn opened_from(
    log: &rtdb_log::DatabaseLog, oldest: &logkeeper_contract::SegmentRef, image: &rtdb_fold_persisted::durable_roots::ColdImage,
) -> Result<cursor::Opening> {
    let predecessor = &oldest.genesis.predecessor;
    let woken = match predecessor {
        logkeeper_contract::Predecessor::Segment { .. } => None,
        _ => Some(crate::recovery::names(predecessor, image) == Some(true)),
    };
    let database = DatabaseId::from_uuid(log.database());
    let opening = cursor::opening(database, image.through.0, oldest.genesis.predecessor_end().0, woken).ok_or_else(|| Anomaly::from_code(
        rtdb_fold_persisted::errors::ROOT_MISMATCH, "The image a writer opens from is not the one its oldest segment continues",
    ))?;
    if opening.parked() {
        image.basis.check(&log.db, image.through, &image.chain(), image.last_masking, Some(&image.root), log.verifier.as_ref())
            .map_err(rtdb_log::basis_refused)?;
    }
    Ok(opening)
}

/// The claim of the writer at `epoch` on the seat `log` holds, from one fresh Logkeeper round, or `None` when the round
/// found another writer's head or a head below the end its predecessor was sealed at. The segment's genesis names that end:
/// it starts right after what Logkeeper's fence returned. The seat's segment is read before the round, so a roll in between
/// only leaves an earlier end to check against.
pub(in crate::pipeline) async fn claim_head(
    log: &rtdb_log::segment_log::SegmentLog, epoch: rtdb_value::coord::WriterEpoch,
) -> Result<Option<cursor::Claim>> {
    let fenced = step::sealed_end(log.seat().ok_or_else(no_writer)?.stand().segment.genesis.base.0);
    let held = log.fresh_head().await.and_then(|head| head.held()).map_err(super::super::segment_log_error)?;
    Ok(cursor::claimed(epoch, held, fenced))
}

/// Whether the log's refusal says that this writer may write no more: another one took its place, its rights are gone, or
/// its database ended.
pub(super) fn ends_writer(error: &SegmentLogError) -> bool { recovery_w36_step::ends_writer(LogRefusal::of(error)) }

impl LogRefusal {
    fn of(error: &SegmentLogError) -> Self {
        match error {
            SegmentLogError::Fenced => Self::Superseded,
            SegmentLogError::Unauthorized | SegmentLogError::NotInScope | SegmentLogError::StorageDenied { .. } => Self::Unauthorized,
            SegmentLogError::Ended { .. } => Self::Ended,
            _ => Self::Other,
        }
    }
}

/// What one recovery of the writer keeps from step to step.
struct SeatRun {
    epoch: AppendAuthority,
    seat: Option<SeatedLog>,
    /// The segment that the recovery began on.
    from: Option<SegmentId>,
    /// The end that the recovered append settled at.
    installed: Option<SettledEnd>,
    claimed: Option<cursor::Claim>,
    roll_error: Option<WriteError>,
}

impl SeatRun {
    /// The run on `seat`, and what the seat's stand says as it begins.
    fn begin(epoch: AppendAuthority, seat: Option<SeatedLog>) -> (Self, Option<StandFlags>) {
        let (stand_flags, from) = match seat.as_ref() {
            Some(seat) => {
                let stand = seat.stand();
                (
                    Some(StandFlags {
                        unknown_seen: stand.unknown_seen(),
                        fence_seen: stand.fence_seen(),
                        reseal_forced: seat.writer.reseal_forced(),
                    }),
                    Some(stand.segment.id),
                )
            }
            None => (None, None),
        };
        (Self { epoch, seat, from, installed: None, claimed: None, roll_error: None }, stand_flags)
    }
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
    let hears = step::hears(lasting::hears_why(stopped.is_some(), &refused.kind), lasting::hears_of_space(stuck.is_some(), &refused.kind));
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

fn may_pass(refused: &Anomaly) -> bool { lasting::passes(&refused.kind, moved(refused)) }

/// What an operator does about a refusal of the writer. `waiting` stands for one that may pass by itself.
fn advice(refused: &Anomaly, waiting: &'static str) -> &'static str {
    match step::advised(may_pass(refused), refused.code == rtdb_log::errors::REPLICATION_DIFFERS) {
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
        let now = self.clock.now();
        let (lasted, stopped) = {
            let mut watched = self.watch.watched();
            let at = watched.at(now);
            let after = lasting::after(watched.failing, attempt, at);
            watched.failing = after.failing;
            if let Some(refused) = refused { watched.refused = Some(refused.clone()); }
            let Some(failing) = after.failing.filter(|_| after.tell) else { return };
            (step::lasted(at, failing.since), watched.refused.clone().unwrap_or_else(unanswered))
        };
        self.tell(&stopped, lasted);
    }

    /// Ends once a recovery or an act that frees log space has to be judged although nothing was heard of it.
    async fn due(&self) {
        loop {
            let due = {
                let mut watched = self.watch.watched();
                let origin = *watched.origin.get_or_insert(self.clock.now());
                let recovery = watched.failing.filter(|failing| step::still_fails(failing.serves)).map(lasting::judged_next);
                recovery.into_iter().chain(self.space.judged_next()).min()
                    .map(|due| origin.saturating_add(std::time::Duration::from_nanos(due)))
            };
            let began = self.watch.0.began.notified();
            let Some(due) = due else { began.await; continue };
            tokio::select! {
                () = self.clock.sleep_until(due) => return,
                () = began => {}
            }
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
        self.seat.phase.recovery_cause().and(self.seat.phase.writer()).map(|writer| writer.writer_epoch.epoch.0)
    }
}

impl AttemptFailureKind {
    fn of(error: &AttemptError) -> Self {
        match answers::attempt(error) {
            Ok(kind) => kind,
            // A missing key prevents the send. A signed but rejected batch needs a fresh segment at the same slot.
            Err(SegmentLogError::KeyUnavailable) => Self::Unsent,
            Err(SegmentLogError::Expired | SegmentLogError::Refused) => Self::Expired,
            Err(_) => Self::Absent,
        }
    }
}

impl RefusalKind {
    fn of(kind: &Kind) -> Self {
        match kind {
            Kind::Conflict(ConflictKind::Quarantined) => Self::Quarantined,
            Kind::Busy(BusyKind::FlushPressure) => Self::FlushPressure,
            Kind::Busy(BusyKind::LogFull) => Self::LogFull,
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
    /// All claims after the acknowledged prefix have drained with definite refusals.
    /// Logkeeper breaks the capability on WallAhead, so renew it before sealing fresh frames.
    pub(super) async fn rewind_wall_ahead(&mut self, first: Version, decided_wall_us: Option<i64>, wall_us: i64) -> Result<()> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let observed_at = decided_wall_us.unwrap_or_else(|| self.database.options.wall.now().as_micros());
        seat.writer.observe_wall_ahead(observed_at, wall_us);
        let stream = self.database.require_prefix()?.stream;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        writer.pipeline.end_generation_and_withdraw_from(first.0);
        let (decided, next_lsn) = resume_position(stream, writer.acknowledged, Version(writer.pipeline.decided_through()))?;
        writer.sequencer.resume(decided);
        writer.next = next_lsn;
        let acknowledged = writer.acknowledged;
        if let Some(seat) = self.database.db_log.seat() {
            seat.witnessed.discard_carried_above(acknowledged);
        }
        match Box::pin(self.database.seat_lifecycle().roll()).await? {
            crate::Roll::InPlace(_) | crate::Roll::Resumed(_) | crate::Roll::NotDue => Ok(()),
            crate::Roll::Fenced | crate::Roll::Lost => Err(no_writer()),
        }
    }

    pub(super) async fn append_failed(&mut self, error: AttemptError) -> Anomaly {
        if let AttemptError::SegmentLog(SegmentLogError::Equivocated { held, sent })
            | AttemptError::MayHold(SegmentLogError::Equivocated { held, sent }) = error
        {
            return self.equivocated(held, sent).await;
        }
        self.begin_write_recovery(error)
    }

    /// Raises the incident of two seals that cannot lie on one history and quarantines the writer over it: a keeper
    /// refused an append, or fencing this writer's segment read a fork.
    pub(in crate::pipeline) async fn equivocated(&mut self, held: Option<BatchSeal>, sent: BatchSeal) -> Anomaly {
        let incident = WriterEquivocation { database: self.database.options.database, held, sent };
        let error = incident.raise(self.database.options.incidents.as_ref());
        self.database.quarantine_writer(held, sent).await;
        error
    }

    pub(in crate::pipeline) fn begin_write_recovery(&mut self, error: AttemptError) -> Anomaly {
        let failure_kind = AttemptFailureKind::of(&error);
        if let AttemptError::SegmentLog(error) | AttemptError::MayHold(error) = &error && ends_writer(error) {
            self.withdraw_writer();
        }
        let anomaly = error.into_anomaly();
        let disposition = failure_kind.disposition(RefusalKind::of(&anomaly.kind), self.reset_context());
        if disposition.kind == RecoveryDispositionKind::WithdrawQuarantined {
            self.withdraw_writer();
            return anomaly;
        }
        if disposition.note_flush_pressure {
            self.note_flush_pressure();
        }
        if self.database.seat.phase.writer().is_some() {
            let resumed = self.resume_in_place(disposition.kind == RecoveryDispositionKind::LocalReset, &anomaly);
            if let Some(cause) = failure_kind.cause_after_resume(resumed.is_some()) {
                self.database.seat.phase.recover(cause);
                self.database.note_recovery_began(Some(&anomaly));
            }
            self.discard_carried_above(resumed);
        }
        told_as(disposition.write.effect(), anomaly)
    }

    /// What the seat and the prefix say of a reset without a recovery.
    fn reset_context(&self) -> LocalResetContext {
        let (has_seat, fence_seen, unknown_seen) = self
            .database
            .db_log
            .seat()
            .map_or((false, false, false), |seat| {
                let stand = seat.stand();
                (true, stand.fence_seen(), stand.unknown_seen())
            });
        let prefix = self.database.seat.phase.prefix();
        let serving_at_prefix = prefix.is_some_and(|state| {
            self.database.seat.phase.serving().is_some_and(|writer| {
                step::serves_at_prefix(writer.acknowledged.0, state.head.0, writer.writer_epoch.epoch.0, state.epoch.0)
            })
        });
        LocalResetContext {
            has_prefix: prefix.is_some(),
            has_seat,
            fence_seen,
            unknown_seen,
            serving_at_prefix,
            has_quota: self.database.db_log.quota_bytes().is_some(),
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
        self.database.seat.phase.recover(RecoveryCause::Other);
        self.database.note_recovery_began(None);
    }

    /// The packet remains in custody even if the read failed definitively.
    /// No later read of this history can recover a missing end. Give up the
    /// writer so its next owner can resolve requests by application receipt.
    pub(in crate::pipeline) async fn settlement_refused(&mut self, refusal: Refusal) -> Anomaly {
        if let Refusal::Equivocated { held, sent } = refusal {
            return self.equivocated(held.map(|seal| *seal), *sent).await.with_prior_use_unknown();
        }
        let stops = rtdb_log::seat::settlement_stops_writer(&refusal);
        let cause = rtdb_log::log_error(refusal).with_prior_use_unknown();
        match recovery_w36_step::after_settlement(stops, self.database.seat.phase.recovering()) {
            AfterSettlement::Withdraw => self.withdraw_unsettled(&cause),
            AfterSettlement::Recover => self.recover_unsettled(),
            AfterSettlement::GoOn => {}
        }
        cause
    }

    /// Withdraws the writer over an append that no later pass can settle, and tells an operator.
    fn withdraw_unsettled(&mut self, cause: &Anomaly) {
        let database = self.database.options.database;
        self.withdraw_writer();
        self.database.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::RECOVERY_REFUSED_TOTAL, crate::errors::RECOVERY_REFUSED.name,
            format!("{}. The writer withdrew with an unsettled append. Resolve it by application receipt", cause.code.name),
        ).with_database(database.to_string()));
        tracing::warn!(%database, code = %cause.code.name, "The writer withdrew with an unsettled append");
    }

    /// Recovers a writer that a failed write left recovering. The failed write keeps its own error. A recovery that
    /// does not finish leaves the writer recovering, or withdraws it, so background recovery and the next write retry it.
    pub(in crate::pipeline) async fn recover_after_failure(&mut self) {
        if let Err(error) = self.recover_writer().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code.name,
                "Writer recovery after a failed write did not finish");
        }
    }

    /// Recovers a writer that a failed write left recovering, then appends the boundary cut its seat's segment owes when
    /// the recovery sealed the writer onward onto a fresh segment.
    pub(in crate::pipeline) async fn recover_writer(&mut self) -> Result<()> {
        let Some(epoch) = self.database.recovering_epoch() else { return Ok(()) };
        let watcher = self.database.recovery_watcher();
        watcher.runs(epoch);
        let recovered = self.recover_prefix().await;
        watcher.ended(epoch, &recovered, self.database.seat.phase.recovering());
        recovered?;
        Box::pin(self.database.flush_writer().cut_owed_boundary(true)).await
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
        let (mut run, stand_flags) = SeatRun::begin(writer_epoch, self.database.db_log.seat().cloned());
        let (mut machine, mut step) = SeatRecoveryMachine::start(cause, stand_flags);
        let head = loop {
            let outcome = match step {
                SeatRecoveryStep::RecoverAppend => self.settle_append(&mut run).await?,
                SeatRecoveryStep::CheckUnfenced => self.check_unfenced(run.seat.as_ref()).await?,
                SeatRecoveryStep::RollSegment => self.roll_segment(&mut run).await?,
                SeatRecoveryStep::ReadFreshHead => self.read_fresh_head(&mut run).await?,
                SeatRecoveryStep::Proceed(head) => break Lsn(head),
                stopped => return Err(self.recovery_stopped(stopped, cause, run.roll_error)),
            };
            step = machine.advance(outcome);
        };
        let kept = self.keep_head(run, acknowledged, head)?;
        self.restore_prefix(writer_epoch, &kept, head).await?;
        self.serve_recovered(writer_epoch, kept, acknowledged, head).await
        }).await
    }

    /// Settles the appends whose outcome is unknown, by a roll or on the segment the writer keeps.
    async fn settle_append(&mut self, run: &mut SeatRun) -> Result<StepOutcome> {
        let seat = run.seat.as_ref().ok_or_else(no_writer)?;
        let from = run.from.ok_or_else(no_writer)?;
        let recovered = match seat.writer.recover_append(&seat.log, from, run.epoch.epoch.0).await {
            Ok(recovered) => recovered.ok_or_else(no_writer)?,
            Err(error) => {
                let error = self.unsettled_write(error).await?;
                // The seat can give up its capability itself: the recovered end disagrees with the settlement of
                // the unknown claim (`Seat::install_settled`), or a fenced reseal could not settle.
                let holds = !seat.writer.is_withdrawn() && seat.writer.holds().await;
                return match answers::after_append(Refused::of(&error), holds) {
                    AfterAppend::Withdraw => Ok(StepOutcome::AppendFencedOrHeadMoved),
                    AfterAppend::Fail => Err(rtdb_log::write_error(error)),
                };
            }
        };
        let (end, settled) = match recovered {
            rtdb_log::seat::Recovered::Rolled { end } => (end, Settled::Rolled {
                recorded: seat.stand().rolled_end(from).map(|recorded| recorded.0), end: end.end(),
            }),
            // A quorum held every batch sent: the writer stays on `from`, and the fresh head it reads must
            // reach the end it resumed through.
            rtdb_log::seat::Recovered::Resumed { through } => {
                (through, Settled::Resumed { same_segment: seat.segment().id == from })
            }
        };
        let rolled = answers::settled_here(settled).ok_or_else(no_writer)?;
        run.installed = Some(end);
        Ok(StepOutcome::AppendRecovered { rolled })
    }

    /// The write error of a refused recovery, for the caller to judge. A refused settlement and two histories are dealt with
    /// here and end the recovery.
    async fn unsettled_write(&mut self, error: RecoveryError) -> Result<WriteError> {
        let error = match error {
            RecoveryError::Settlement(refusal) => return Err(self.settlement_refused(refusal).await),
            RecoveryError::Write(error) => error,
        };
        match equivocation(error) {
            Ok((held, sent)) => Err(self.equivocated(held, sent).await),
            Err(error) => Ok(error),
        }
    }

    async fn check_unfenced(&mut self, seat: Option<&SeatedLog>) -> Result<StepOutcome> {
        let seat = seat.ok_or_else(no_writer)?;
        self.database.require_locally_clear()?;
        if seat.log.quarantined().await.map_err(rtdb_log::log_error)? {
            self.withdraw_writer();
            return Err(no_writer());
        }
        let unfenced = seat.writer.unfenced(seat.log.segments().as_ref()).await == Ok(true);
        let fence_seen = step::is_fenced(unfenced, seat.stand().fence_seen());
        Ok(StepOutcome::Unfenced { unfenced, fence_seen })
    }

    async fn roll_segment(&mut self, run: &mut SeatRun) -> Result<StepOutcome> {
        let SeatRun { seat, from, roll_error, .. } = run;
        let seat = seat.as_ref().ok_or_else(no_writer)?;
        let from = from.ok_or_else(no_writer)?;
        let published = rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint::newest_in(
                        self.database.store.as_ref(), self.database.options.database, from,
        ).await?;
        let outcome = match seat.writer.roll(from, published.map(|published| published.into_checkpoint())).await {
            Ok(_) => RollOutcome::Rolled,
            Err(error) => {
                let error = self.unsettled_write(error).await?;
                let (doubtful, holds) = (seat.stand().unknown_seen(), seat.writer.holds().await);
                let outcome = answers::after_roll(Refused::of(&error), doubtful, holds);
                *roll_error = Some(error);
                outcome
            }
        };
        Ok(StepOutcome::Roll(outcome))
    }

    /// A recovering writer reads the head under its own writer epoch: a fenced or ended log refuses it.
    async fn read_fresh_head(&mut self, run: &mut SeatRun) -> Result<StepOutcome> {
        run.claimed = claim_head(&self.database.db_log, run.epoch.epoch).await?;
        Ok(StepOutcome::FreshHead(run.claimed.as_ref().map(cursor::Claim::head)))
    }

    /// Why a recovery ends at `step`, which asks for no outcome. A step that does ask is none to stop at, so the writer is
    /// withdrawn as for an outcome that no step asked for.
    fn recovery_stopped(&mut self, step: SeatRecoveryStep, cause: RecoveryCause, roll_error: Option<WriteError>) -> Anomaly {
        match step {
            SeatRecoveryStep::Withdraw => {
                self.withdraw_writer();
                no_writer()
            }
            SeatRecoveryStep::FailUnreachable => rtdb_log::log_error(logkeeper_contract::Refusal::Unreachable),
            SeatRecoveryStep::FailRollError => roll_error.map_or_else(no_writer, rtdb_log::write_error),
            SeatRecoveryStep::Unasked | SeatRecoveryStep::RecoverAppend | SeatRecoveryStep::CheckUnfenced
                | SeatRecoveryStep::RollSegment | SeatRecoveryStep::ReadFreshHead | SeatRecoveryStep::Proceed(_) => {
                tracing::error!(?cause, "The writer recovery got an outcome that it did not ask for");
                self.withdraw_writer();
                no_writer()
            }
        }
    }

    /// The right to replay up to `head`, which `run` read last. A head that lacks what the writer acknowledged withdraws it.
    fn keep_head(&mut self, run: SeatRun, acknowledged: Lsn, head: Lsn) -> Result<cursor::Kept> {
        let SeatRun { claimed, installed, .. } = run;
        let claim = claimed.ok_or_else(no_writer)?;
        let kept = match cursor::kept(claim, acknowledged.0, installed) {
            Ok(kept) => kept,
            Err(cursor::NotKept::Foreign) => {
                self.withdraw_writer();
                return Err(no_writer());
            }
            Err(cursor::NotKept::Lost(protected)) => {
                self.withdraw_writer();
                return Err(rtdb_log::segment_log::log_head_regressed(head, Lsn(protected)));
            }
        };
        Ok(kept)
    }

    /// Replays the prefix up to the kept head and finishes what an earlier writer left open there.
    async fn restore_prefix(&mut self, writer_epoch: AppendAuthority, kept: &cursor::Kept, head: Lsn) -> Result<()> {
        self.database.catch_up(Lsn(kept.head())).await?;
        self.database.require_authority(writer_epoch)?;
        if let Some(seat) = self.database.db_log.seat() {
            if let Err(error) = row_deadlines::settle(&seat.log).await {
                // A reservation that this segment cannot settle is settled by the roll of the next recovery.
                self.database.seat.phase.recover(RecoveryCause::Reservation);
                return Err(error);
            }
            self.database.upgrade_reaction_debt(&seat.log, writer_epoch).await?;
            self.database.arm_recovered_reaction_conversions(&seat.log).await?;
        }
        self.database.settle_last_restore(writer_epoch).await?;
        self.database.open_automatic_expiry().await?;
        self.database.bound_reclaim.restart();
        self.database.bound_seed.restart();
        let stand = self.database.db_log.seat().ok_or_else(no_writer)?.stand();
        self.database.write_view().keep_rolled_evidence(writer_epoch, &stand).await?;
        self.database.write_view().keep_full_evidence_packs(writer_epoch, &stand.segment, head).await?;
        Ok(())
    }

    /// Serves the replayed prefix, where `kept` covers it.
    async fn serve_recovered(
        &mut self, writer_epoch: AppendAuthority, kept: cursor::Kept, acknowledged: Lsn, head: Lsn,
    ) -> Result<()> {
        let state = self.database.seat.phase.prefix().ok_or_else(no_writer)?;
        let Some(serving) = state.replayed().and_then(|replayed| kept.serving(replayed)) else {
            self.withdraw_writer();
            return Err(no_writer());
        };
        if let Some(gate) = self.database.seat.phase.writer().and_then(|writer| writer.hold_gate.as_ref()) {
            gate.settle_recovered(head).await?;
        }
        if let Some(seat) = self.database.db_log.seat() {
            let confirmed = if head > acknowledged && seat.witnessed.has_unfolded() {
                self.database.db_log.folded_witness_through_in(Lsn(acknowledged.0 + 1)..=head).await?
            } else {
                std::collections::BTreeSet::new()
            };
            let replayed = self.database.require_prefix()?;
            seat.witnessed.settle_recovered(&confirmed, replayed.witnessed, replayed.witnessed_bound());
        }
        let stream = state.stream;
        self.database.resume_root_observations().await?;
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        // catch_up already folded every frame. The successor's pipeline starts from the prefix at its serving head.
        let pipeline = self.database.write_view().successor_pipeline(&serving)?;
        let (decided, next_lsn) = resume_position(stream, Lsn(serving.head()), Version(pipeline.decided_through()))?;
        self.database.require_live_append(writer_epoch)?;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        writer.pipeline = pipeline;
        writer.acknowledged = Lsn(serving.head());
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
        let opening = |database| cursor::opening(database, head, head, None).unwrap();

        let claim = claim_head(&writer.db_log, epoch).await.unwrap().unwrap();
        assert!(claim.opens(opening(foreign)).is_none());
        let claim = claim_head(&writer.db_log, epoch).await.unwrap().unwrap();
        assert!(claim.opens(opening(own)).unwrap().serving(other.state().replayed().unwrap()).is_none());
        let claim = claim_head(&writer.db_log, epoch).await.unwrap().unwrap();
        let serving = claim.opens(opening(own)).unwrap().serving(writer.state().replayed().unwrap()).unwrap();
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
            (shifted, limit, limit, rtdb_history::errors::VERSION_UNMAPPED),
            (shifted, limit - 40, 0, rtdb_history::errors::VERSION_UNMAPPED),
            (shifted, 0, limit, rtdb_history::errors::VERSION_UNMAPPED),
            (FrameCoordinates::aligned(-1), limit, limit, rtdb_history::errors::SHARD_FRAME_UNSUPPORTED),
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
            &request, TransactionOrder::Local, &VerifiedClaims::default(), None, rtdb_tx::adapter::FreshPremises::NONE,
        ).await.unwrap();
        let Planned::Append(write) = planned else { panic!("expected a fresh decision") };
        let position = write.version;
        let window = std::time::Duration::from_secs(3600);
        let mut control = db.writes().reserve_control(epoch, Record::Beacon).unwrap();
        let section = rtdb_fold_persisted::sections::HistoryWindow { micros: window.as_micros() as u64 };
        control.entry.sections = rtdb_history::Entry::new(vec![
            rtdb_value::schema::Framed::encode(&section).unwrap(),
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
        assert_eq!(writer.next, next(head).unwrap());
        assert_eq!(writer.pipeline.durable().head().applied_version(), version);
        assert_eq!(writer.pipeline.meta().history_window(), window);
        let replay = db.apply_transaction(&request).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), position.0);
        let resumed = db.seat.phase.serving().unwrap();
        assert_eq!(resumed.acknowledged, head);
        assert_eq!(resumed.next, next(head).unwrap());
        assert_eq!(resumed.sequencer.last(), version);
        let after = db.apply_transaction(&put(2, 2, "after")).await.unwrap();
        assert_eq!(after.basis.position(), version.0 + 1);
    }

    #[test]
    fn only_a_definite_segment_refusal_can_require_a_reseal_or_keep_the_key() {
        for (error, expected) in [
            (SegmentLogError::KeyUnavailable, AttemptFailureKind::Unsent),
            (SegmentLogError::Refused, AttemptFailureKind::Expired),
            (SegmentLogError::Expired, AttemptFailureKind::Expired),
            (SegmentLogError::Fenced, AttemptFailureKind::Absent),
        ] {
            assert_eq!(AttemptFailureKind::of(&AttemptError::SegmentLog(error.clone())), expected);
            assert_eq!(AttemptFailureKind::of(&AttemptError::MayHold(error)), AttemptFailureKind::MayHold);
        }
    }

    /// Paired histories: a batch every member refused `Fenced` holds nothing, while a batch whose first group committed
    /// before its second was refused `Fenced` may hold the first. The same log error is definite only in the first.
    #[test]
    fn a_refusal_after_part_of_the_batch_may_have_landed_is_never_definite() {
        let refusals = [
            SegmentLogError::Fenced,
            SegmentLogError::Expired,
            SegmentLogError::Refused,
            SegmentLogError::KeyUnavailable,
            SegmentLogError::PastEnd { last_allowed: Lsn(9), end: None },
            SegmentLogError::Unauthorized,
            SegmentLogError::Ended { size: Lsn(9), split: true },
            SegmentLogError::Full,
            SegmentLogError::Unavailable,
            SegmentLogError::WallAhead { wall_us: 9 },
            SegmentLogError::Conflict { head: Lsn(9) },
        ];
        for refusal in refusals {
            let unsent = AttemptFailureKind::of(&AttemptError::SegmentLog(refusal.clone()));
            let held = AttemptFailureKind::of(&AttemptError::MayHold(refusal.clone()));
            assert_eq!(held, AttemptFailureKind::MayHold, "{refusal:?}");
            assert!(!held.is_definite(), "{refusal:?}");
            let ctx = LocalResetContext {
                has_prefix: true, has_seat: true, fence_seen: true, unknown_seen: false, serving_at_prefix: true, has_quota: true,
            };
            let kind = super::super::super::segment_log_error(refusal.clone()).kind;
            let disposition = held.disposition(RefusalKind::of(&kind), ctx);
            assert_eq!(disposition.write, WriteState::MaybeHeld, "{refusal:?} after a committed group is answered as unknown");
            assert_eq!(disposition.kind, RecoveryDispositionKind::Recover(RecoveryCause::Other), "{refusal:?} never resets locally");
            assert!(unsent.is_definite(), "{refusal:?} with nothing held stays definite");
        }
        let anomaly = || super::super::order_error("The group was not prepared");
        assert!(AttemptFailureKind::of(&AttemptError::Local(anomaly())).is_definite(), "nothing was sent");
        let failures = [
            AttemptError::BeforeAppend(anomaly()),
            AttemptError::Local(anomaly()),
            AttemptError::Unresolved(anomaly()),
            AttemptError::SegmentLog(SegmentLogError::Refused),
            AttemptError::MayHold(SegmentLogError::Refused),
            AttemptError::Reserving(anomaly()),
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
        let refused = db.writes().append_failed(AttemptError::SegmentLog(SegmentLogError::Fenced)).await;
        assert_eq!(refused.code, rtdb_log::errors::WRITER_FENCED, "every member refused: nothing landed");
        assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);

        let held = db.writes().append_failed(AttemptError::MayHold(SegmentLogError::Fenced)).await;
        assert_eq!(held.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
        assert_eq!(held.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
        assert_eq!(held.retry(), rtdb_value::error::Retry::ResolveFirst);
        assert_eq!(held.context["cause"], rtdb_log::errors::WRITER_FENCED.name);
    }

    #[test]
    fn failure_disposition_exhaustive_matrix_matches_contract() {
        let failures = [
            AttemptFailureKind::Unsent,
            AttemptFailureKind::Expired,
            AttemptFailureKind::Absent,
            AttemptFailureKind::Indefinite,
            AttemptFailureKind::MayHold,
            AttemptFailureKind::Reserving,
        ];
        let kinds = [
            Kind::Conflict(ConflictKind::Quarantined),
            Kind::Busy(BusyKind::FlushPressure),
            Kind::Busy(BusyKind::LogFull),
            Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
        ];

        for failure in failures {
            for anomaly_kind in &kinds {
                for bits in 0u8..64 {
                    let ctx = LocalResetContext {
                        has_prefix: (bits & 1) != 0,
                        has_seat: (bits & 2) != 0,
                        fence_seen: (bits & 4) != 0,
                        unknown_seen: (bits & 8) != 0,
                        serving_at_prefix: (bits & 16) != 0,
                        has_quota: (bits & 32) != 0,
                    };
                    let d = failure.disposition(RefusalKind::of(anomaly_kind), ctx);

                    // Quarantined + definite always withdraws without wrapping or pressure.
                    if failure.is_definite() && anomaly_kind == &Kind::Conflict(ConflictKind::Quarantined) {
                        assert_eq!(d.kind, RecoveryDispositionKind::WithdrawQuarantined);
                        assert!(!d.note_flush_pressure);
                        assert_eq!(d.write, WriteState::NotSent);
                        continue;
                    }

                    // Flush pressure notification.
                    let expected_pressure = anomaly_kind == &Kind::Busy(BusyKind::FlushPressure)
                        || (ctx.has_quota && anomaly_kind == &Kind::Busy(BusyKind::LogFull));
                    assert_eq!(d.note_flush_pressure, expected_pressure);

                    // Local reset eligibility.
                    let expected_local_reset = ctx.has_prefix
                        && ctx.has_seat
                        && match failure {
                            AttemptFailureKind::Expired => false,
                            AttemptFailureKind::Unsent => {
                                !ctx.fence_seen && !ctx.unknown_seen && ctx.serving_at_prefix
                            }
                            AttemptFailureKind::Absent | AttemptFailureKind::Indefinite | AttemptFailureKind::MayHold
                            | AttemptFailureKind::Reserving => false,
                        };
                    if expected_local_reset {
                        assert_eq!(d.kind, RecoveryDispositionKind::LocalReset);
                    } else {
                        assert_eq!(d.kind, RecoveryDispositionKind::Recover(failure.recovery_cause()));
                    }

                    // A batch the log may hold is never told as refused, whatever refusal the error names.
                    let held = matches!(failure,
                        AttemptFailureKind::Indefinite | AttemptFailureKind::MayHold | AttemptFailureKind::Reserving);
                    assert_eq!(d.write, if held { WriteState::MaybeHeld } else { WriteState::NotSent });

                    // Mode after resume fallback.
                    assert_eq!(failure.cause_after_resume(true), None);
                    assert_eq!(failure.cause_after_resume(false), Some(failure.recovery_cause()));
                }
            }
        }
    }

    #[test]
    fn seat_recovery_machine_exhaustive_combinations_cover_every_branch() {
        let causes = [RecoveryCause::Expired, RecoveryCause::Reservation, RecoveryCause::Other];
        let mut stand_options = vec![None];
        for bits in 0u8..8 {
            stand_options.push(Some(StandFlags {
                unknown_seen: (bits & 1) != 0,
                fence_seen: (bits & 2) != 0,
                reseal_forced: (bits & 4) != 0,
            }));
        }

        for cause in causes {
            for stand in &stand_options {
                let (mut m, first) = SeatRecoveryMachine::start(cause, *stand);
                match stand {
                    None => {
                        assert_eq!(first, SeatRecoveryStep::ReadFreshHead);
                        let mut m_some = m;
                        assert_eq!(m_some.advance(StepOutcome::FreshHead(Some(9))), SeatRecoveryStep::Proceed(9));
                        let mut m_none = m;
                        assert_eq!(m_none.advance(StepOutcome::FreshHead(None)), SeatRecoveryStep::Withdraw);
                    }
                    Some(s) if s.unknown_seen => {
                        // unknown_seen takes priority over fence_seen and reseal_forced for both causes.
                        assert_eq!(first, SeatRecoveryStep::RecoverAppend);
                        let mut m_fenced = m;
                        assert_eq!(
                            m_fenced.advance(StepOutcome::AppendFencedOrHeadMoved),
                            SeatRecoveryStep::Withdraw
                        );
                        let mut m_resumed = m;
                        let resumed = m_resumed.advance(StepOutcome::AppendRecovered { rolled: false });
                        if cause == RecoveryCause::Reservation {
                            assert_eq!(resumed, SeatRecoveryStep::CheckUnfenced, "no head write settled the reservation");
                        } else {
                            assert_eq!(resumed, SeatRecoveryStep::ReadFreshHead);
                        }
                        assert_eq!(m.advance(StepOutcome::AppendRecovered { rolled: true }), SeatRecoveryStep::ReadFreshHead);
                        let mut m_ok = m;
                        assert_eq!(m_ok.advance(StepOutcome::FreshHead(Some(4))), SeatRecoveryStep::Proceed(4));
                        let mut m_lost = m;
                        assert_eq!(m_lost.advance(StepOutcome::FreshHead(None)), SeatRecoveryStep::Withdraw);
                    }
                    Some(s) if s.fence_seen => {
                        assert_eq!(first, SeatRecoveryStep::Withdraw);
                    }
                    Some(s) if cause == RecoveryCause::Reservation || cause == RecoveryCause::Other && s.reseal_forced => {
                        assert_eq!(first, SeatRecoveryStep::CheckUnfenced);

                        // Unfenced false + fence_seen true => Withdraw.
                        let mut m_fenced = m;
                        assert_eq!(
                            m_fenced.advance(StepOutcome::Unfenced { unfenced: false, fence_seen: true }),
                            SeatRecoveryStep::Withdraw
                        );
                        // Unfenced false + fence_seen false => FailUnreachable.
                        let mut m_unreach = m;
                        assert_eq!(
                            m_unreach.advance(StepOutcome::Unfenced { unfenced: false, fence_seen: false }),
                            SeatRecoveryStep::FailUnreachable
                        );

                        // Unfenced true => RollSegment, test all 5 RollOutcome variants.
                        assert_eq!(
                            m.advance(StepOutcome::Unfenced { unfenced: true, fence_seen: false }),
                            SeatRecoveryStep::RollSegment
                        );

                        let mut m_rolled = m;
                        assert_eq!(m_rolled.advance(StepOutcome::Roll(RollOutcome::Rolled)), SeatRecoveryStep::ReadFreshHead);
                        assert_eq!(m_rolled.advance(StepOutcome::FreshHead(Some(12))), SeatRecoveryStep::Proceed(12));

                        let mut m_unknown = m;
                        assert_eq!(
                            m_unknown.advance(StepOutcome::Roll(RollOutcome::UnknownWithUnknownSeen)),
                            SeatRecoveryStep::RecoverAppend
                        );
                        let mut m_kept = m_unknown;
                        let kept = m_kept.advance(StepOutcome::AppendRecovered { rolled: false });
                        if cause == RecoveryCause::Reservation {
                            assert_eq!(kept, SeatRecoveryStep::FailUnreachable, "the next recovery rolls again");
                        } else {
                            assert_eq!(kept, SeatRecoveryStep::ReadFreshHead);
                        }
                        assert_eq!(m_unknown.advance(StepOutcome::AppendRecovered { rolled: true }), SeatRecoveryStep::ReadFreshHead);
                        assert_eq!(m_unknown.advance(StepOutcome::FreshHead(Some(13))), SeatRecoveryStep::Proceed(13));

                        let mut m_lost = m;
                        assert_eq!(m_lost.advance(StepOutcome::Roll(RollOutcome::LostHold)), SeatRecoveryStep::Withdraw);

                        let mut m_moved = m;
                        assert_eq!(
                            m_moved.advance(StepOutcome::Roll(RollOutcome::FencedOrHeadMoved)),
                            SeatRecoveryStep::Withdraw
                        );

                        let mut m_err = m;
                        assert_eq!(m_err.advance(StepOutcome::Roll(RollOutcome::OtherError)), SeatRecoveryStep::FailRollError);
                    }
                    Some(_) => {
                        // Expired without unknown_seen (even with reseal_forced) or Other with neither.
                        assert_eq!(first, SeatRecoveryStep::ReadFreshHead);
                        let mut m_ok = m;
                        assert_eq!(m_ok.advance(StepOutcome::FreshHead(Some(7))), SeatRecoveryStep::Proceed(7));
                        let mut m_lost = m;
                        assert_eq!(m_lost.advance(StepOutcome::FreshHead(None)), SeatRecoveryStep::Withdraw);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn rejected_append_preserves_pending_witness_and_recovers_previously_unknown_committed_entry() {
        use std::collections::VecDeque;
        use std::sync::{Arc, Mutex};

        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use rtdb_fold_persisted::durable_roots::ColdImage;
        use rtdb_log::{PoolLog, seat::test_support::{AckRewrite, InterceptAck}};

        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let log = PoolLog::over(
            rtdb_effects::system::monotonic(),
            Arc::new(cell.logs.handle(1)),
            cell.logs.segment_keys(),
            cell.logs.verifier(),
            rtdb_log::CellLimits::TEST_DEFAULT,
            crate::pipeline::test_support::cell_logs::CellLogs::scope(),
        ).database(DATABASE);
        let current = log.head().await.unwrap();
        let root = ColdImage::of_cold_head(&current.value).unwrap();
        let Sealed::Hot { head, writer } = log.heads().seal(
            SealEnvelope::new(&log.db, current.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { panic!("expected hot seal") };
        let script = Arc::new(Mutex::new(VecDeque::new()));
        let (wrapped, _) = InterceptAck::new(writer, Arc::clone(&script));
        let mut db = cell.storage.writer_state(DATABASE).await.unwrap();
        db.seat_lifecycle().open_writer(crate::recovery::Won {
            log, writer: Box::new(wrapped), version: head.version, root, tail: Vec::new(),
        }).await.unwrap();

        // First transaction commits at `seed_lsn`, leaving unfolded pending witness W0 (through = seed_lsn).
        let seed = db.apply_transaction(&put(1, 1, "seed")).await.unwrap();
        let seed_lsn = db.seat.phase.serving().unwrap().acknowledged;
        let seed_pos = seed.basis.position();
        assert!(db.db_log.seat().unwrap().witnessed.has_unfolded());

        // Second transaction carries W0 onto `seed_lsn + 1`, commits on keepers, but returns a truncated short-quorum reply.
        script.lock().unwrap().push_back(AckRewrite::TruncateQuorum);
        let unknown_req = put(2, 2, "unknown-committed");
        let err = db.apply_transaction(&unknown_req).await.unwrap_err();
        assert_eq!(err.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
        assert_eq!(err.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
        let seat = db.db_log.seat().unwrap();
        assert!(seat.stand().unknown_seen());
        assert!(seat.witnessed.has_unfolded(), "rejected reply must not clear carried pending witness W0");
        assert!(db.seat.phase.recovering());

        // Authoritative recovery, live here since the keepers hold the batch, discovers committed `seed_lsn + 1`, replays its receipt,
        // independently confirms W0 was folded inside `seed_lsn + 1`, and settles W0.
        db.writes().recover_writer().await.unwrap();
        let writer = db.seat.phase.serving().unwrap();
        assert_eq!(writer.acknowledged, Lsn(seed_lsn.0 + 1));
        assert!(!db.db_log.seat().unwrap().witnessed.has_unfolded());

        let replay = db.apply_transaction(&unknown_req).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), seed_pos + 1);

        let after = db.apply_transaction(&put(3, 3, "after")).await.unwrap();
        assert_eq!(after.basis.position(), seed_pos + 2);
    }

    #[tokio::test]
    async fn settlement_refusals_carry_the_prior_doubt_and_distinguish_an_unrecorded_end() {
        use crate::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let denied = db.writes().settlement_refused(Refusal::StorageDenied {
            operation: logkeeper_contract::ObjectOperation::Get, object: "packet".into(),
        }).await;
        assert_eq!(denied.code, rtdb_blob::error::PERMISSION_DENIED);
        assert_eq!(denied.context["object"], "packet");
        assert!(denied.prior_use_unknown());
        assert_eq!(denied.effect(), OutcomeEffect::MayHaveApplied);
        assert!(db.seat.phase.writer().is_none());
        let incidents = cell.incidents.take();
        assert!(incidents.iter().any(|incident| incident.detail.starts_with(denied.code.name)));

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        let busy = db.writes().settlement_refused(Refusal::Busy).await;
        assert!(busy.prior_use_unknown());
        assert!(db.seat.phase.recovering());
        let missing = db.writes().settlement_refused(Refusal::EndUnrecorded).await;
        assert_eq!(missing.code, rtdb_log::errors::LOG_END_UNRECORDED);
        assert_eq!(missing.effect(), OutcomeEffect::MayHaveApplied);
        assert!(db.seat.phase.writer().is_none());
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
        assert!(db.db_log.seat().unwrap().witnessed.has_unfolded());

        let epoch = db.authority().unwrap();
        let req2 = put(2, 2, "never-landed");
        let Planned::Append(write2) = db.writes().decide_one(
            &req2, TransactionOrder::Local, &VerifiedClaims::default(), None, rtdb_tx::adapter::FreshPremises::NONE,
        ).await.unwrap() else { panic!("expected fresh decision") };
        let mut authority = db.write_view().append_authority(epoch.epoch).unwrap();
        let _prepared = authority.prepare(vec![write2]).await.unwrap_or_else(|_| panic!("prepare append"));
        // Prepared carried W0 onto `seed_lsn + 1`, but that entry never committed.
        let _ = db.writes().begin_write_recovery(AttemptError::MayHold(SegmentLogError::Corrupted));
        assert!(db.seat.phase.recovering());

        // Recovery finds head == acknowledged == seed_lsn: W0 was NOT folded and must remain pending.
        db.writes().recover_writer().await.unwrap();
        let writer = db.seat.phase.serving().unwrap();
        assert_eq!(writer.acknowledged, seed_lsn);
        assert!(db.db_log.seat().unwrap().witnessed.has_unfolded());

        // Retry commits at `seed_lsn + 1` and folds preserved W0 into that entry.
        let retried = db.apply_transaction(&req2).await.unwrap();
        assert!(!retried.replayed);
        assert_eq!(retried.basis.position(), seed_pos + 1);
        let retried_lsn = db.seat.phase.serving().unwrap().acknowledged;
        assert_eq!(retried_lsn, Lsn(seed_lsn.0 + 1));
        let confirmed = db.db_log.folded_witness_through_in(retried_lsn..=retried_lsn).await.unwrap();
        assert_eq!(confirmed, std::collections::BTreeSet::from([seed_lsn]));
    }

    #[tokio::test]
    async fn history_a_takeover_settles_interior_prefix_and_lost_group_two_absent_vs_committed_across_same_node_return() {
        use std::collections::VecDeque;
        use std::sync::Mutex;

        use logkeeper_contract::{Heads, Next, SealEnvelope, Sealed};
        use rtdb_fold_persisted::durable_roots::ColdImage;
        use rtdb_log::{
            PoolLog,
            seat::test_support::{AckRewrite, InterceptAck},
        };
        use crate::pipeline::tests::put;
        use crate::test_support::{Cell, DATABASE};

        use logkeeper_contract::KeeperId;

        async fn decide(db: &mut WriterCore, requests: &[GuardedWrite]) -> Vec<Append> {
            let mut writes = Vec::new();
            for request in requests {
                let Planned::Append(mut write) = db.writes().decide_one(
                    request, TransactionOrder::Local, &VerifiedClaims::default(), None,
                    rtdb_tx::adapter::FreshPremises::NONE,
                ).await.unwrap() else { panic!("expected a fresh decision") };
                write.materialize_entry().unwrap();
                writes.push(write);
            }
            writes
        }

        let (k1, k2, k3) = (KeeperId(1), KeeperId(2), KeeperId(3));
        for (holders, fence, installed) in [
            (vec![k1], vec![k2, k3], false),
            (vec![k1], vec![k1, k2], true),
            (vec![k1, k2], vec![k2, k3], true),
        ] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let log_a = PoolLog::over(
                rtdb_effects::system::monotonic(),
                Arc::new(cell.logs.handle(1)),
                cell.logs.segment_keys(),
                cell.logs.verifier(),
                rtdb_log::CellLimits::TEST_DEFAULT,
                crate::pipeline::test_support::cell_logs::CellLogs::scope(),
            )
            .database(DATABASE);
            let current = log_a.head().await.unwrap();
            let root = ColdImage::of_cold_head(&current.value).unwrap();
            let Sealed::Hot { head: head_a, writer: writer_a } = log_a
                .heads()
                .seal(SealEnvelope::new(&log_a.db, current.version, Next::Hot { checkpoint: None, last_allowed: None }))
                .await
                .unwrap()
            else {
                panic!("expected hot seal for writer A");
            };
            let script = Arc::new(Mutex::new(VecDeque::new()));
            let (wrapped_a, _) = InterceptAck::new(writer_a, Arc::clone(&script));
            let mut db_a = cell.storage.writer_state(DATABASE).await.unwrap();
            db_a.seat_lifecycle()
                .open_writer(crate::recovery::Won {
                    log: log_a,
                    writer: Box::new(wrapped_a),
                    version: head_a.version,
                    root,
                    tail: Vec::new(),
                })
                .await
                .unwrap();
            let epoch_a = db_a.authority().unwrap();

            let first = [put(1, 1, "one"), put(2, 2, "two"), put(3, 3, "three")];
            let second = [put(4, 4, "four"), put(5, 5, "five"), put(6, 6, "six")];
            let writes = decide(&mut db_a, &first).await;
            let receipts = db_a.writes().commit_group(epoch_a, writes).await.unwrap().receipts();
            let two = receipts[1].basis.position();
            let writes = decide(&mut db_a, &second).await;
            let start = writes[0].at;
            let origin = db_a.db_log.seat().unwrap().segment();
            let mut authority = db_a.write_view().append_authority(epoch_a.epoch).unwrap();
            let prepared = authority.prepare(writes).await.unwrap_or_else(|_| panic!("prepare append"));
            let packet: Vec<_> = prepared.records.iter().map(|(_, record)| record.clone()).collect();
            let five_digest = prepared.frame_digest(1);
            let five_at = Lsn(start.0 + 1);
            let expectation = logkeeper_contract::AppendExpectation::for_records(
                origin.id, start, &packet, prepared.witness_ceiling,
            ).unwrap();
            if holders.len() == 2 {
                script.lock().unwrap().push_back(AckRewrite::TruncateQuorum);
            }
            cell.logs.keepers().partition_segment(origin.id, start, holders, fence);
            let Sending::Sent(sent) = authority.send(prepared, AppendKind::Submits).await else { panic!("claim") };
            let Err(AppendFailed::Unknown(failed)) = sent.await else { panic!("lost suffix reply") };
            let error = db_a.writes().append_failed(failed).await;
            assert_eq!(error.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
            assert!(db_a.db_log.seat().unwrap().stand().unknown_seen());
            assert!(db_a.seat.phase.recovering());

            let mut db_b = cell.writer(DATABASE, 2).await;
            let epoch_b = db_b.authority().unwrap();
            assert!(epoch_b.epoch.0 > epoch_a.epoch.0);
            let observer = cell.logs.handle(0);
            let recovered = expectation.settle(&observer, &observer, &origin, cell.logs.verifier().as_ref()).await.unwrap();
            match recovered {
                logkeeper_contract::AppendSettlement::Admitted(batch) => {
                    assert!(installed);
                    let verifier = cell.logs.verifier();
                    assert_eq!(expectation.authenticated_position(&origin, &batch, five_at, verifier.as_ref()).unwrap(),
                        packet[1].plain_commit);
                    assert!(expectation.authenticated_position(&origin, &batch, Lsn(start.0 - 1), verifier.as_ref()).is_err());
                    assert_eq!(db_b.state().frame_digests(five_at, five_at).as_deref(), Some(five_digest.as_slice()));
                }
                logkeeper_contract::AppendSettlement::Excluded { through } => {
                    assert!(!installed);
                    assert_eq!(through.0 + 1, start.0);
                }
                logkeeper_contract::AppendSettlement::Lost(_) => panic!("no loss declared"),
                logkeeper_contract::AppendSettlement::Undecided => panic!("a successor is installed"),
            }
            assert!(db_a.writes().recover_writer().await.is_err());
            assert_eq!(db_b.writes().tx_status(&first[1].key).await.unwrap().basis.position(), two);
            assert_eq!(crate::pipeline::tests::visible_docs(&db_b).await, if installed { 6 } else { 3 });
            let mut five_position = None;
            for index in [0, 2, 1] {
                let request = &second[index];
                let status = db_b.writes().tx_status(&request.key).await;
                assert_eq!(status.is_ok(), installed);
                let before = db_b.state().head;
                let receipt = db_b.apply_transaction(request).await.unwrap();
                assert_eq!(receipt.replayed, installed);
                if installed {
                    assert_eq!(receipt.basis, status.unwrap().basis);
                    assert_eq!(receipt.basis.position(), two + 2 + index as u64);
                    assert_eq!(db_b.state().head, before);
                } else {
                    assert!(db_b.state().head > before);
                    assert_eq!(receipt.basis.position(), db_b.state().stream.version(db_b.state().head).unwrap().0);
                }
                if index == 1 {
                    five_position = Some(receipt.basis.position());
                }
            }
            let five_position = five_position.unwrap();
            if !installed {
                assert!(five_position > two + 4);
                assert_ne!(db_b.state().frame_digests(five_at, five_at).as_deref(), Some(five_digest.as_slice()));
            }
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
            let parked = returned.seat_lifecycle().park_cold().await.unwrap();
            returned.seat_lifecycle().seal_parked(parked).await.unwrap();
            let mut cold = cell.writer(DATABASE, 2).await;
            let after_park = cold.apply_transaction(&second[1]).await.unwrap();
            assert!(after_park.replayed);
            assert_eq!(after_park.basis, replay.basis);
            assert_eq!(crate::pipeline::tests::visible_docs(&cold).await, 6);
        }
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
        let lost = cell.logs.declare_loss(DATABASE, successor, durable_at).await.unwrap();
        assert_eq!(lost.db(), DATABASE);
        assert_eq!(lost.durable(), Some(durable_at));
        assert_eq!(lost.successor(), successor);

        // Opening a writer on the declared-loss database fails explicitly (`Gone`) rather than fabricating history.
        let reopen_err = cell.logs.writer(DATABASE, 2).await.err().expect("lost database cannot reopen");
        assert!(reopen_err.is_gone());
    }
}
