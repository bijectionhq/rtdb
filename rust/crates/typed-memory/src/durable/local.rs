//! Single-process RTDB. No background task, network, clock or implicit retention policy.
//! The host supplies the log ([`rtdb_frame_evidence::decision_log`]), and every decision goes into it whole.
use std::{io, sync::Arc};
#[cfg(test)]
use std::fs;

use rtdb_effects::journal::{AnswerGuard, CommitError, Held, Journal, Position, Write};
use {rtdb_frame_evidence::{certificate::SealedFrame, decision_log::{Claim, CreateLog, Decision, DecisionLog, DeclaredLoss, OpenLog, Refusal as LogRefusal, ReplayLog, ReplayedLog, Settled, Tip}, frame_header::DecisionKind}, rtdb_history::history_pin::{FeedPinRequest, PinAccount, PinTerms, RaisedFloor}};
use rtdb_typed::{
    changes::ChangeCursor, generation_floor::GenerationLease, query::Query, read::{ReadRefusal, WorkClock},
    submit::{Evidence, Head, Refusal, Submit},
};
use {rtdb_value::{codec::read_image, coord::{TimedCut, Version}, error::Anomaly, hash::Digest, timestamp::Timestamp}, rtdb_domain::{scope::{DecisionScope, ScopeFilter}, lapse::WitnessedLower}};

use super::{
    DecisionOutcome, DurableSession, ExpiryPage, LocalSubmission, Opening, Projection, Recovery, Restored,
    SweepFailure, Swept, checkpoint::snapshot_bytes, invalid, wal::Medium, writer::Capacity,
};
use crate::memory::{CursorPin, MemoryDatabase, MemoryRead, ReadOptions, SubmitOrder};

#[path = "local_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_step;
#[path = "local_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_w29_step;
use local_w29_step::PageEnd;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_w42_step;
use local_w42_step::Failure;

const FORMAT: &[u8; 8] = b"RTDBKPR1";

/// The largest checkpoint image of a standalone database, unless its host sets another limit.
pub const DEFAULT_IMAGE_LIMIT: usize = 256 << 20;
/// The largest limit that a host can set.
pub const MAX_IMAGE_LIMIT: usize = 1 << 30;

pub(super) mod family;

/// The journal of a registered installation. Its host projection is opaque, so its entries are too.
pub struct KeeperMedium(pub(super) Box<dyn Journal>);

#[derive(Debug)]
pub(super) struct AppendFailure {
    pub(super) decisions: Vec<DecisionOutcome>,
    pub(super) source: CommitError,
}

impl std::fmt::Display for AppendFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("keeper append failed")
    }
}

impl std::error::Error for AppendFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.source) }
}

impl KeeperMedium {
    fn write_records(
        &mut self, through: u64, records: &[Vec<u8>], delivered: impl Fn(Held) -> Result<Held, CommitError>,
    ) -> io::Result<()> {
        let start = self.0.end();
        require!(local_w42_step::ends_at(start, records.len() as u64, through), "unexpected decision ordinal");
        let mut decisions = Vec::with_capacity(records.len());
        for (index, bytes) in records.iter().enumerate() {
            let at = local_w42_step::ordinal(start, index as u64);
            let position = Position::Decision(at);
            match self.0.commit(Write { position, bytes }).and_then(&delivered) {
                Ok(Held(expected)) => {
                    require!(expected.position == position && self.0.end() == at, "wrong keeper receipt");
                    decisions.push(DecisionOutcome::Held(expected));
                }
                Err(source) => return failed_append(decisions, source, at, through),
            }
        }
        Ok(())
    }
}

fn failed_append(mut decisions: Vec<DecisionOutcome>, source: CommitError, at: u64, through: u64) -> io::Result<()> {
    decisions.push(match &source {
        CommitError::Unknown(expected, _) => {
            require!(expected.position == Position::Decision(at), "wrong keeper expectation");
            DecisionOutcome::Unknown(*expected)
        }
        CommitError::Refused(_) => DecisionOutcome::Refused(at),
    });
    decisions.extend((at..through).map(|previous| DecisionOutcome::Unattempted(local_w42_step::ordinal(previous, 0))));
    Err(io::Error::other(AppendFailure { decisions, source }))
}

/// The physical outcome of a submission that could not deliver a live reply.
/// A retry must retain its identity even when this particular attempt wrote nothing.
#[derive(Debug)]
pub enum SubmissionFailure {
    /// The proposal failed admission before reaching the log.
    TooLarge,
    Refused(LogRefusal),
    Unknown(Box<Claim>),
    /// A declared database loss leaves this packet's admission undetermined.
    DeclaredLoss(DeclaredLoss),
    /// Delivery failed after the turn. Only a fresh barrier contributes a tip.
    /// A retry of an earlier decision may therefore have no new tip.
    Withheld { held: Option<Tip>, delivery: io::Error },
    Storage(io::Error),
}

impl std::fmt::Display for SubmissionFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge => std::fmt::Display::fmt(&Capacity, out),
            Self::Refused(reason) => std::fmt::Display::fmt(reason, out),
            Self::Unknown(_) => out.write_str("reopen to settle the uncertain append"),
            Self::DeclaredLoss(loss) => std::fmt::Display::fmt(loss, out),
            Self::Withheld { held: Some(tip), delivery } => write!(out, "decision {} held, delivery failed: {delivery}", tip.sequence),
            Self::Withheld { held: None, delivery } => write!(out, "reply withheld without a new decision: {delivery}"),
            Self::Storage(error) => std::fmt::Display::fmt(error, out),
        }
    }
}

impl std::error::Error for SubmissionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(reason) => Some(reason),
            Self::Storage(error) | Self::Withheld { delivery: error, .. } => Some(error),
            Self::DeclaredLoss(loss) => Some(loss),
            Self::TooLarge | Self::Unknown(_) => None,
        }
    }
}

impl From<SubmissionFailure> for io::Error {
    fn from(error: SubmissionFailure) -> Self {
        let kind = match &error {
            SubmissionFailure::TooLarge => io::ErrorKind::FileTooLarge,
            SubmissionFailure::Storage(source) => source.kind(),
            _ => io::ErrorKind::Other,
        };
        io::Error::new(kind, error)
    }
}

/// A submission with its physical evidence, kept together across host maintenance.
#[derive(Debug)]
pub struct WitnessedSubmission {
    pub outcome: Result<Evidence, Refusal>,
    /// Only a new barrier of this call is named here.
    pub held: Option<Tip>,
}

/// Hands the frames of a standalone database to its log as decisions. `tip` is behind the last frame that the log took, held
/// or not.
pub(super) struct LogMedium {
    pub(super) log: Box<dyn DecisionLog>,
    tip: Tip,
    image_limit: usize,
    /// Every answer that is still being delivered has a clone.
    answers: Arc<()>,
}

impl LogMedium {
    fn new(log: Box<dyn DecisionLog>) -> Self {
        let tip = log.tip();
        Self { log, tip, image_limit: DEFAULT_IMAGE_LIMIT, answers: Arc::new(()) }
    }

    /// Whether the log holds every decision up to `sequence`, and none after it.
    pub(super) fn holds(&self, sequence: u64) -> bool {
        local_w42_step::holds(self.tip == self.log.tip(), self.tip.sequence, sequence)
    }

    fn answer_guard(&self) -> io::Result<AnswerGuard> {
        Ok(AnswerGuard::new((self.log.answer_guard()?, Arc::clone(&self.answers))))
    }

    pub(super) fn answering(&self) -> bool { local_w42_step::answering(Arc::strong_count(&self.answers)) }
}

/// The first byte of a journal entry says what it decided. Its frame names the version that it leaves behind.
fn decision_kind(entry: &[u8]) -> io::Result<DecisionKind> {
    entry.get(..1).and_then(|tag| read_image(tag).ok()).ok_or_else(|| invalid("unknown or empty WAL decision"))
}

impl Medium for LogMedium {
    type Error = io::Error;

    fn object_limit(&self) -> usize { MAX_IMAGE_LIMIT }
    fn record_limit(&self) -> usize { self.log.append_limit() }
    fn growth_limit(&self) -> usize { self.image_limit }

    /// One append of the log carries all the records, so they are durable together or not at all.
    fn append(&mut self, through: u64, records: &[Vec<u8>]) -> io::Result<()> {
        for record in records {
            let (stamp, entry) = super::stamped(record)?;
            let decision = Decision::new(self.tip, decision_kind(entry)?, Version(stamp.position), record)
                .ok_or_else(|| SubmissionFailure::Refused(LogRefusal::OutOfOrder))?;
            self.log.append(decision).map_err(SubmissionFailure::Refused)?;
            self.tip = decision.next();
        }
        require!(self.tip.sequence == through, "unexpected decision ordinal");
        match self.log.barrier() {
            Settled::Held(tip) => {
                require!(tip == self.tip, "the log holds another tip");
                Ok(())
            }
            Settled::Refused(refusal) => Err(SubmissionFailure::Refused(refusal).into()),
            Settled::Unknown(claim) => Err(SubmissionFailure::Unknown(claim).into()),
            Settled::DeclaredLoss(loss) => Err(SubmissionFailure::DeclaredLoss(loss).into()),
        }
    }
}

impl Medium for KeeperMedium {
    type Error = io::Error;

    fn object_limit(&self) -> usize { self.0.object_limit() }

    fn append(&mut self, through: u64, records: &[Vec<u8>]) -> io::Result<()> {
        self.write_records(through, records, Ok)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn append_losing_reply(&mut self, through: u64, records: &[Vec<u8>]) -> io::Result<()> {
        self.write_records(through, records, |held| {
            if held.0.position == Position::Decision(through) {
                return Err(CommitError::Unknown(held.0, io::Error::other("injected WAL sync failure")));
            }
            Ok(held)
        })
    }
}

pub(super) fn restore<T: Recovery, D>(
    keeper: Box<dyn Journal>, sequence: u64, database: MemoryDatabase, destination: D,
    target: &mut T, now: impl FnOnce() -> Timestamp,
    before_repair: impl FnOnce(&dyn Journal) -> io::Result<()>,
) -> Result<DurableSession<KeeperMedium, D>, T::Error>
where T::Error: From<super::RotationError> {
    let at = keeper.root().0;
    require!(at == sequence, "checkpoint ordinal mismatch");
    DurableSession::<KeeperMedium, D>::recover_with(at, database, destination, target, |writer, retired| {
        before_repair(writer.log.file.0.as_ref())?;
        writer.record_barrier(retired, || Ok(now())).map_err(|error| {
            super::RotationError::Repair { through: at, error: error.into() }.into()
        })
    }, |apply| {
        let mut last = at;
        let mut failed = None;
        let result = keeper.replay(&mut |ordinal, raw| {
            require!(last.checked_add(1) == Some(ordinal), "misplaced keeper decision");
            last = ordinal;
            let (stated, entry) = super::stamped(raw)?;
            match apply(entry) {
                Ok(stamp) => super::require_stamped(stamp, stated),
                Err(error) => {
                    failed = Some(error);
                    Err(invalid("decision projection failed"))
                }
            }
        });
        if let Some(error) = failed { return Err(error); }
        result?;
        let end = keeper.end();
        require!(last == end, "incomplete keeper suffix");
        Ok((end, KeeperMedium(keeper)))
    }, Ok)
}

fn recover(
    log: impl ReplayLog, id: [u8; 16], key: [u8; 32], target: &mut impl Recovery<Error = io::Error>,
    now: impl FnOnce() -> io::Result<Timestamp>,
) -> io::Result<DurableSession<LogMedium>> {
    let (root, bytes) = log.root();
    let restored = Restored::read(FORMAT, bytes, Opening::Independent { id, key })?;
    require!(
        root.sequence == restored.sequence && root.version == restored.database.cut().basis.version(),
        "checkpoint tip mismatch"
    );
    DurableSession::<LogMedium>::recover_with(root.sequence, restored.database, (), target, |writer, retired| {
        writer.record_barrier(retired, now)
    }, |apply| {
        let mut tip = root;
        let replayed = log.replay(&mut |decision| {
            let raw = decision.body();
            let (stamp, entry) = super::stamped(raw)?;
            // The signed header of a frame and its sealed body say the same, and each decision follows the last one.
            let stated = Decision::new(tip, decision_kind(entry)?, Version(stamp.position), raw);
            require!(
                stated.is_some_and(|stated| {
                    local_w42_step::bound_frame(
                        stated.kind() == decision.kind(), stated.prior() == decision.prior(), stated.next() == decision.next(),
                    )
                }),
                "misbound keeper decision"
            );
            super::require_stamped(apply(entry)?, stamp)?;
            tip = decision.next();
            Ok(())
        })?;
        require!(tip == replayed.tip(), "incomplete keeper suffix");
        Ok((tip.sequence, replayed))
    }, |replayed| Ok(LogMedium::new(replayed.activate()?)))
}

enum Storage {
    Memory(MemoryDatabase),
    Durable { journal: DurableSession<LogMedium> },
}

/// Admission by a ready, locked durable writer. The read can be historical.
/// This does not certify the returned rows or imply replication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableRead(crate::memory::AdmittedRead);

impl DurableRead {
    pub fn cut(self) -> TimedCut { self.0.cut() }
}

/// Neither local form can substitute for a verified replicated certificate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalRead {
    Memory(crate::memory::AdmittedRead),
    Durable(DurableRead),
}

impl LocalRead {
    pub fn cut(self) -> TimedCut {
        match self {
            Self::Memory(read) => read.cut(),
            Self::Durable(read) => read.cut(),
        }
    }
}

/// An isolated writer. Each durable turn journals only its incremental effects.
/// Explicit checkpoints keep all retained history and retire the covered WAL.
/// A failed barrier leaves the outcome uncertain and requires a fresh open.
pub struct LocalDatabase {
    storage: Storage,
}

impl LocalDatabase {
    pub fn memory(id: [u8; 16], key: [u8; 32]) -> Self {
        Self { storage: Storage::Memory(MemoryDatabase::create(id, key)) }
    }

    /// Create a new directory under an existing parent. Never initialize on open.
    pub fn create(dir: impl CreateLog, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        let database = MemoryDatabase::create(id, key);
        let image = snapshot_bytes(FORMAT, &database, 0)?;
        let log = dir.create(id, key, Tip::birth(database.cut().basis.version()), &image)?;
        let journal = DurableSession::created(LogMedium::new(log), database);
        Self::durable(journal)
    }

    /// Read the caller's Store clock only if recovery must date prefix retirement.
    pub fn open(dir: impl OpenLog, id: [u8; 16], key: [u8; 32], now: impl FnOnce() -> Timestamp) -> io::Result<Self> {
        Self::from_log(dir.open(id, key)?, id, key, || Ok(now()))
    }

    /// Recover from an exclusive log with its own fallible retirement clock.
    /// The caller need not sample that clock before replay or before retirement.
    pub fn from_log(
        log: impl ReplayLog, id: [u8; 16], key: [u8; 32], now: impl FnOnce() -> io::Result<Timestamp>,
    ) -> io::Result<Self> {
        let journal = recover(log, id, key, &mut (), now)?;
        Self::durable(journal)
    }

    fn durable(journal: DurableSession<LogMedium>) -> io::Result<Self> {
        let writer = Self { storage: Storage::Durable { journal } };
        let _delivery = writer.answer_guard()?;
        Ok(writer)
    }

    /// How large a checkpoint image may become, [`DEFAULT_IMAGE_LIMIT`] unless it is set and at most [`MAX_IMAGE_LIMIT`]. A
    /// decision that adds to the database is refused as [`SubmissionFailure::TooLarge`] where the next image would be larger,
    /// and the writer goes on. What only removes is admitted up to the largest limit.
    pub fn limit_image(&mut self, limit: usize) -> io::Result<()> {
        require!(local_w42_step::image_fits(limit, MAX_IMAGE_LIMIT), "image limit above the largest");
        let _delivery = self.answer_guard()?;
        match &mut self.storage {
            Storage::Memory(_) => Err(io::ErrorKind::Unsupported.into()),
            Storage::Durable { journal } => {
                journal.log.file.image_limit = limit;
                Ok(())
            }
        }
    }

    fn log(&self) -> io::Result<&dyn DecisionLog> {
        match &self.storage {
            Storage::Memory(_) => Err(io::ErrorKind::Unsupported.into()),
            Storage::Durable { journal } => Ok(&*journal.log.file.log),
        }
    }

    /// The last decision that the log holds.
    pub fn tip(&self) -> io::Result<Tip> {
        let _delivery = self.answer_guard()?;
        Ok(self.log()?.tip())
    }

    /// Whether an uncertain write or an interrupted checkpoint stopped this writer. It answers nothing until a new opening.
    pub fn stopped(&self) -> bool {
        match &self.storage {
            Storage::Memory(_) => false,
            Storage::Durable { journal } => journal.stopped(),
        }
    }

    /// The decision that stopped this writer, if nobody knows its outcome. Ask a new opening for it with [`Self::settle`].
    pub fn unsettled(&self) -> Option<Claim> { self.log().ok().and_then(|log| log.unsettled()).cloned() }

    /// What became of a decision whose outcome was unknown to an earlier opening.
    pub fn settle(&self, claim: &Claim) -> io::Result<Settled> {
        self.ready()?;
        self.deliver(self.log()?.settle(claim)?)
    }

    /// The newest signed frame that shows a version was committed, and where it stands. A verifier needs no body for it.
    pub fn witness(&self) -> io::Result<(Tip, SealedFrame)> {
        self.ready()?;
        self.deliver(self.log()?.witness()?)
    }

    /// Whether a checkpoint would erase something that is owed, or shorten a long log.
    pub fn checkpoint_due(&self) -> io::Result<bool> {
        let _delivery = self.answer_guard()?;
        Ok(match &self.storage {
            Storage::Memory(_) => false,
            Storage::Durable { journal } => journal.erase_checkpoint_due() || journal.log.file.log.compaction_due(),
        })
    }
    pub(super) fn keeper_incarnation(&self) -> Option<[u8; 16]> {
        match &self.storage {
            Storage::Memory(_) => None,
            Storage::Durable { journal } => Some(journal.log.file.log.incarnation()),
        }
    }

    fn database(&self) -> &MemoryDatabase {
        match &self.storage {
            Storage::Memory(db) => db,
            Storage::Durable { journal, .. } => journal.database(),
        }
    }

    fn answer_guard(&self) -> io::Result<Option<AnswerGuard>> {
        let (stopped, guard) = match &self.storage {
            Storage::Memory(_) => (None, None),
            Storage::Durable { journal, .. } => (Some(journal.stopped()), Some(journal.log.file.answer_guard()?)),
        };
        if !local_step::may_answer(stopped) {
            return Err(io::Error::other("uncertain write, reopen local database"));
        }
        Ok(guard)
    }

    fn ready(&self) -> io::Result<()> {
        self.answer_guard().map(drop)
    }

    // Drop the admission guard before any exclusive keeper operation. Reacquire
    // it for every live reply, even a refusal or retry with no journal effect.
    // A storage error carries its own outcome and must escape unchanged.
    fn turn<T>(&mut self, apply: impl FnOnce(&mut Self) -> io::Result<T>) -> io::Result<T> {
        self.ready()?;
        let reply = apply(self)?;
        self.deliver(reply)
    }

    fn deliver<T>(&self, reply: T) -> io::Result<T> {
        let _delivery = self.answer_guard()?;
        Ok(reply)
    }

    /// Includes keeper retirement when this handle owns a directory.
    pub fn erase_status(&self, id: &[u8; 16]) -> io::Result<Result<rtdb_typed::purge::ErasureState, Anomaly>> {
        let _answer = self.answer_guard()?;
        Ok(match &self.storage {
            Storage::Memory(db) => db.erase_status(id),
            Storage::Durable { journal, .. } => journal.erase_status(id),
        })
    }

    /// Recheck the live writer before serving a cached answer at this cut.
    /// A replacement writer invalidates the handle even if the cut is unchanged.
    /// This observation neither forks the database nor licenses a later write.
    pub fn current_cut(&self) -> io::Result<TimedCut> {
        self.guard_cut().map(|(cut, _)| cut)
    }

    /// Keep the returned guard through live answer delivery. Memory-only
    /// observations need no file lock. Drop before writing or reopening.
    pub fn guard_cut(&self) -> io::Result<(TimedCut, Option<super::AnswerGuard>)> {
        let guard = self.answer_guard()?;
        Ok((self.database().cut(), guard))
    }

    /// Lend the live source and its immutable birth under one answer guard.
    /// A nested source read borrows the same guard instead of locking again.
    pub fn observe_source<R>(&self, read: impl FnOnce(&dyn super::transitions::Source) -> R) -> io::Result<R> {
        let _guard = self.answer_guard()?;
        Ok(match self.keeper_incarnation() {
            Some(birth) => super::transitions::with_installation(self.database(), birth, read),
            None => super::transitions::with_member(self.database(), read),
        })
    }

    /// A snapshot reports only its own memory. Use [`Self::erase_status`] for file removal.
    /// Detached snapshots permit all native read APIs without exposing the live writer.
    /// Answers recorded on this copy belong to it alone. Use [`Self::read`] for
    /// observations that a later submission on this writer can present.
    pub fn snapshot(&self) -> io::Result<MemoryDatabase> {
        let _answer = self.answer_guard()?;
        Ok(self.database().fork_snapshot())
    }

    fn register<T>(&mut self, apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>) -> io::Result<Result<T, Anomaly>> {
        self.turn(|writer| writer.apply_register(apply))
    }

    fn apply_register<T>(&mut self, apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>) -> io::Result<Result<T, Anomaly>> {
        match &mut self.storage {
            Storage::Memory(db) => Ok(apply(db)),
            Storage::Durable { journal, .. } => journal.register(&[], |_, _| Ok(0), apply).map(|(reply, _)| reply),
        }
    }

    /// Recheck a read under the live writer, including its private cut token.
    pub fn admit_read(&self, read: &MemoryRead) -> io::Result<Result<LocalRead, Anomaly>> {
        let _answer = self.answer_guard()?;
        Ok(self.database().admit_read(read).map(|admitted| match &self.storage {
            Storage::Memory(_) => LocalRead::Memory(admitted),
            Storage::Durable { .. } => LocalRead::Durable(DurableRead(admitted)),
        }))
    }

    /// Read at a retained cut and keep any recorded answers for later guards.
    /// A durable writer syncs their bodies before returning their handles.
    pub async fn read(
        &mut self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize,
        now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, ReadRefusal>> {
        self.read_with_options(queries, at, scope, budget, ReadOptions::default(), now, clock).await
    }

    /// Inline and unasked observations need no WAL decision. Recorded answers
    /// (including fused components) share their read's cut and retention rules.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_with_options(
        &mut self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize,
        options: ReadOptions, now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, ReadRefusal>> {
        self.ready()?;
        let reply = match &mut self.storage {
            Storage::Memory(db) => db.read_with_options(queries, at, scope, budget, options, now, clock).await,
            Storage::Durable { journal, .. } => journal.read_with_options(queries, at, scope, budget, options, now, clock).await?,
        };
        // A recorded answer may itself require an exclusive journal turn.
        self.deliver(reply)
    }

    /// The outer error describes publication or delivery. The inner outcome is exactly the native judge's,
    /// including refusals which may have installed a retry receipt.
    /// Call `witness_time` before using bounded keys with a physical clock.
    /// Until the first witness, the supplied stamp is also the logical clock.
    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionScope, time: Timestamp)
        -> Result<Result<Evidence, Refusal>, SubmissionFailure>
    {
        self.submission(
            |writer| writer.order(request, principal, visibility, time, None, None),
            |reply, _| reply.unticketed(),
        )
    }

    /// Submit at a physical time, and record that time as witnessed. One decision carries both.
    pub fn submit_witnessed(&mut self, request: &Submit, principal: Digest, visibility: &DecisionScope, now: Timestamp)
        -> Result<WitnessedSubmission, SubmissionFailure>
    {
        let witness = WitnessedLower::from_persisted_widened(now);
        self.submission(
            |writer| writer.order(request, principal, visibility, now, Some(witness), None),
            |reply, held| WitnessedSubmission { outcome: reply.unticketed(), held },
        )
    }

    /// Submit with custody evidence issued for this database. The lease and the
    /// mutation are judged in the same transition, including recorded refusals.
    pub fn submit_with_lease(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionScope,
        time: Timestamp, lease: &GenerationLease,
    ) -> Result<SubmitOrder, SubmissionFailure> {
        self.submission(|writer| writer.order(request, principal, visibility, time, None, Some(lease)), |reply, _| reply)
    }

    fn held_tip(&self) -> Option<Tip> {
        match &self.storage {
            Storage::Memory(_) => None,
            Storage::Durable { journal } => Some(journal.log.file.log.tip()),
        }
    }

    fn submission<T>(
        &mut self, apply: impl FnOnce(&mut Self) -> io::Result<SubmitOrder>,
        deliver: impl FnOnce(SubmitOrder, Option<Tip>) -> T,
    ) -> Result<T, SubmissionFailure> {
        self.ready().map_err(SubmissionFailure::Storage)?;
        // The WAL sequence advances before the barrier. Only the decision log
        // can tell us that this call actually installed a new tip.
        let before = self.held_tip();
        let reply = apply(self);
        let held = self.held_tip().filter(|tip| Some(*tip) != before);
        let reply = reply.map_err(|error| {
            if error.get_ref().is_some_and(|cause| cause.is::<Capacity>()) {
                return SubmissionFailure::TooLarge;
            }
            match local_w42_step::classify(error.downcast::<SubmissionFailure>(), held) {
                Failure::Reported(failure) => failure,
                Failure::Withheld(tip, delivery) => SubmissionFailure::Withheld { held: Some(tip), delivery },
                Failure::Storage(error) => SubmissionFailure::Storage(error),
            }
        })?;
        let _delivery = self.answer_guard().map_err(|delivery| SubmissionFailure::Withheld { held, delivery })?;
        Ok(deliver(reply, held))
    }

    fn order(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionScope,
        time: Timestamp, witness: Option<WitnessedLower>, lease: Option<&GenerationLease>,
    ) -> io::Result<SubmitOrder> {
        let at = self.database().submission_time(time, witness);
        let prepared = match self.database().prepare_order(request, principal, at, false) {
            Ok(prepared) => prepared,
            Err(reason) => return Ok(SubmitOrder::Refused(reason)),
        };
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: self.database().cut(), prepared: &prepared, principal, visibility, stamp: time, witness, cover: None, lease, versions: None,
        };
        self.publish(input)
    }

    fn publish(&mut self, input: LocalSubmission<'_>) -> io::Result<SubmitOrder> {
        let prepared = input.prepared;
        let answer = match &mut self.storage {
            Storage::Durable { journal, .. } => {
                let retention = crate::memory::RetentionPolicy::Keep;
                journal.submit(input, |_| {
                    Ok(Projection { retention, checkpoint_host_bytes: 0, metadata: Vec::new(), value: () })
                })?.map_err(|_| invalid("unrequested version refusal"))?.answer
            }
            Storage::Memory(db) => input.order(db).map_err(|_| invalid("unrequested version refusal"))?.0,
        };
        answer.submitted(prepared.ordinals()).ok_or_else(|| invalid("missing submitted slot"))
    }

    /// One expiry page, ordered with the same authority as a hosted sweep.
    /// The caller supplies a safe lower bound and a fresh random nonce per call.
    /// If the next expiry is already due, schedule another turn.
    pub fn sweep_expired(
        &mut self, witnessed: Timestamp, nonce: [u8; 24],
    ) -> io::Result<Result<Swept, SweepFailure>> {
        self.turn(|writer| {
            let swept = match writer.database().expiry_page(witnessed, || nonce) {
                Ok(Some(page)) => {
                    writer.fold_time(witnessed)?;
                    writer.sweep_page(page)?
                }
                Ok(None) => Ok(None),
                Err(error) => Err(SweepFailure::Database(error)),
            };
            Ok(swept.map(|cut| Swept { cut, next: writer.database().next_expiry() }))
        })
    }

    /// The cut that one page made, if it changed anything.
    fn sweep_page(&mut self, page: ExpiryPage) -> io::Result<Result<Option<Head>, SweepFailure>> {
        let order = match page.publish(|input| self.publish(input)) {
            Ok(result) => result?,
            Err(error) => return Ok(Err(SweepFailure::Database(error))),
        };
        let end = match order.unticketed() {
            Ok(Evidence::Applied { head, .. }) => PageEnd::Applied(head),
            Ok(Evidence::Validated { .. }) => PageEnd::Validated,
            Ok(Evidence::Unrecorded(reason) | Evidence::Refused(reason)) | Err(reason) => PageEnd::Refused(reason),
        };
        Ok(local_w29_step::swept_cut(end).map_err(SweepFailure::Refused))
    }

    pub fn pin_feed(&mut self, request: FeedPinRequest, principal: &[u8], terms: PinTerms, time: Timestamp)
        -> io::Result<Result<TimedCut, Anomaly>>
    {
        self.register(|db| db.pin_feed(request, principal, terms, time))
    }

    pub fn release_feed_pin(&mut self, client: u64, principal: &[u8], time: Timestamp)
        -> io::Result<Result<(), Anomaly>>
    {
        self.register(|db| db.release_feed_pin(client, principal, time))
    }

    /// Fold an externally witnessed lower bound. Commit timestamps never expire a hold.
    pub fn witness_time(&mut self, lower: Timestamp) -> io::Result<()> {
        self.turn(|writer| writer.fold_time(lower))
    }

    fn fold_time(&mut self, lower: Timestamp) -> io::Result<()> {
        match &mut self.storage {
            Storage::Durable { journal, .. } => {
                journal.witness(WitnessedLower::from_persisted_widened(lower))?;
                journal.flush()
            }
            Storage::Memory(db) => {
                db.witness_time(lower);
                db.reclaim_expired_receipts();
                Ok(())
            }
        }
    }

    /// Fold the witness and fire every due deadline in one journal decision.
    /// Firing can change a slot without advancing the head position.
    pub fn fire_due_deadlines(&mut self, witnessed: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.turn(|writer| match &mut writer.storage {
            Storage::Memory(db) => {
                let reply = db.fire_due_deadlines(witnessed);
                db.reclaim_expired_receipts();
                Ok(reply)
            }
            Storage::Durable { journal, .. } => {
                journal.witness(WitnessedLower::from_persisted_widened(witnessed))?;
                let reply = journal.fire()?;
                journal.finish_reply(reply)
            }
        })
    }

    /// Apply a window against the retained witness. Replay installs the
    /// resolved target and clamp even if the opening clock or policy changes.
    pub fn reclaim_window(&mut self, policy: crate::memory::RetentionPolicy) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.turn(|writer| writer.collect(writer.database().retention_target(policy)))
    }

    pub fn reclaim(&mut self, requested: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.turn(|writer| writer.collect(requested))
    }

    fn collect(&mut self, requested: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        match &mut self.storage {
            Storage::Durable { journal, .. } => journal.collect(requested),
            Storage::Memory(db) => Ok(db.reclaim(requested)),
        }
    }

    pub fn enroll_cursor(&mut self, cursor: ChangeCursor, client: u64, principal: &[u8], time: Timestamp, account: Option<PinAccount>)
        -> io::Result<Result<CursorPin, Anomaly>>
    {
        self.register(|db| db.enroll_cursor(cursor, client, principal, time, account))
    }

    pub fn advance_cursor_pin(&mut self, pin: &mut CursorPin, cursor: ChangeCursor, time: Timestamp)
        -> io::Result<Result<(), Anomaly>>
    {
        self.ready()?;
        let mut next = pin.stage_advance();
        let result = self.apply_register(|db| db.advance_cursor_pin(&mut next, cursor, time))?;
        // Updating the caller's pin is part of delivering the live answer.
        let _delivery = self.answer_guard()?;
        if result.is_ok() { *pin = next; }
        Ok(result)
    }

    pub fn release_cursor_pin(&mut self, pin: CursorPin, time: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.register(|db| db.release_cursor_pin(pin, time))
    }

    /// The log selects the new image, retires the keys of what it covers, drops it and waits for the signed removal.
    /// Sample the caller's Store clock only after that retirement completes.
    pub fn checkpoint(&mut self, now: impl FnOnce() -> Timestamp) -> io::Result<()> { self.try_checkpoint(|| Ok(now())) }

    /// The same checkpoint, dated by a clock that can fail. Then the removal is done and stays undated, so its erases stay
    /// pending until a later checkpoint dates them.
    pub fn try_checkpoint(&mut self, now: impl FnOnce() -> io::Result<Timestamp>) -> io::Result<()> {
        self.turn(|writer| match &mut writer.storage {
            Storage::Memory(_) => Err(io::ErrorKind::Unsupported.into()),
            Storage::Durable { journal } => journal.checkpoint(FORMAT, now),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::read::AnswerWitness;
    use rtdb_typed::{model::{ColumnDef, ColumnType, TableDef, TableName}, submit::Mutation};
    use {rtdb_value::coord::{DatabaseId, LogId}, rtdb_domain::retry_identity::RetryIdentity};

    const ID: [u8; 16] = [1; 16];
    const KEY: [u8; 32] = [9; 32];

    #[test]
    fn the_last_batch_can_end_at_the_largest_ordinal_but_never_wrap() {
        let start = u64::MAX - 2;
        assert!(local_w42_step::ends_at(start, 2, u64::MAX));
        assert_eq!(local_w42_step::ordinal(start, 1), u64::MAX);
        assert!(!local_w42_step::ends_at(start, 3, 0));
        assert!(local_w42_step::ends_at(u64::MAX, 0, u64::MAX));
        assert!(!local_w42_step::holds(false, u64::MAX, u64::MAX));
    }

    #[test]
    fn exact_decisions_settle_across_reopen_and_expire_only_through_the_checkpoint() -> io::Result<()> {
        use rtdb_effects::journal::{CommitError, Held, JournalDirectory, Kind, Position, Settlement, Write};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let dir = || rtdb_local_log::Directory::new(&path);
        let mut keeper = JournalDirectory::create(dir(), Kind::Installation, ID, KEY, b"initial")?;
        let first = Write { position: Position::Decision(1), bytes: b"first" };
        let second = Write { position: Position::Decision(2), bytes: b"second" };
        let Held(one) = keeper.commit(first).map_err(io::Error::other)?;
        let Held(two) = keeper.commit(second).map_err(io::Error::other)?;
        assert_eq!(keeper.commit(first).ok(), Some(Held(one)));
        assert!(matches!(keeper.commit(Write { bytes: b"other", ..first }), Err(CommitError::Refused(_))));
        let Held(root) = keeper.commit(Write { position: Position::Checkpoint(1), bytes: b"root" })
            .map_err(io::Error::other)?;
        drop(keeper);
        let keeper = JournalDirectory::open(dir(), Kind::Installation, ID, KEY)?;
        assert_eq!(keeper.settle(one)?, Settlement::Retired);
        assert_eq!(keeper.settle(two)?, Settlement::Held(Held(two)));
        assert_eq!(keeper.settle(root)?, Settlement::Held(Held(root)));
        let mut other = two;
        other.digest[0] ^= 1;
        assert_eq!(keeper.settle(other)?, Settlement::Excluded);
        other.installation[0] ^= 1;
        assert!(keeper.settle(other).is_err());
        let separate = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut independent = JournalDirectory::create(rtdb_local_log::Directory::new(&separate), Kind::Installation, ID, KEY, b"initial")?;
        assert_eq!(independent.settle(one).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        let Held(another) = independent.commit(first).map_err(io::Error::other)?;
        assert_eq!(one.installation, another.installation);
        assert_ne!(one.incarnation, another.incarnation);
        assert_eq!(independent.settle(one).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(keeper.settle(another).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(independent.settle(root).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        drop(independent);
        fs::remove_dir_all(separate)?;
        let mut tail = Vec::new();
        keeper.replay(&mut |at, bytes| { tail.push((at, bytes.to_vec())); Ok(()) })?;
        assert_eq!(tail, [(2, b"second".to_vec())]);
        drop(keeper);
        fs::remove_dir_all(path)
    }

    fn suffix(db: &mut LocalDatabase) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        session(db).log.file.log.replay(&mut |decision| { bytes.extend_from_slice(decision.body()); Ok(()) })?;
        Ok(bytes)
    }

    fn session(db: &mut LocalDatabase) -> &mut DurableSession<LogMedium> {
        let Storage::Durable { journal, .. } = &mut db.storage else { panic!("expected a directory") };
        journal
    }

    fn retry_key(tag: u8) -> RetryIdentity {
        let mut payload = [1; 16];
        payload[1] = tag;
        RetryIdentity::perpetual(payload).unwrap()
    }

    fn request() -> Submit {
        Submit {
            database_id: LogId::of(DatabaseId(ID)).bytes(), retry_key: retry_key(1),
            guards: vec![], alternative: None, within: None, fence_lineage: None, blinding: None,
            ops: vec![Mutation::Define(TableDef {
                table: TableName::new("app", "items").unwrap(),
                columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
                indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
            })],
        }
    }

    fn submit(db: &mut LocalDatabase) -> Evidence {
        db.submit(&request(), [4; 32], &DecisionScope::unrestricted(), Timestamp(1)).unwrap().unwrap()
    }

    #[test]
    fn interrupted_group_discloses_only_each_turn_and_reopens_the_uncertain_decision() -> io::Result<()> {
        use rtdb_effects::journal::{JournalDirectory, Kind, Settlement};

        struct LoseSecond(KeeperMedium);
        impl Medium for LoseSecond {
            type Error = io::Error;
            fn object_limit(&self) -> usize { self.0.object_limit() }
            fn append(&mut self, through: u64, records: &[Vec<u8>]) -> io::Result<()> {
                self.0.write_records(through, records, |held| match held.0.position {
                    Position::Decision(2) => Err(CommitError::Unknown(held.0, io::Error::other("lost second reply"))),
                    _ => Ok(held),
                })
            }
        }

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let dir = || rtdb_local_log::Directory::new(&path);
        let database = MemoryDatabase::create(ID, KEY);
        let image = snapshot_bytes(FORMAT, &database, 0)?;
        let keeper = JournalDirectory::create(dir(), Kind::Installation, ID, KEY, &image)?;
        let mut writer = DurableSession::created(LoseSecond(KeeperMedium(keeper)), database);
        assert!(writer.begin_group());
        let first = writer.begin_reply()?;
        assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?);
        writer.flush()?;
        let held = writer.defer(first, ())?;
        let read = writer.begin_reply()?;
        let stationary = writer.defer(read, ())?;
        let second = writer.begin_reply()?;
        for at in [18, 19] {
            assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(at)))?);
            writer.flush()?;
        }
        let split = writer.defer(second, ())?;
        let last = writer.begin_reply()?;
        assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(20)))?);
        writer.flush()?;
        let tail = writer.defer(last, ())?;

        let failed = writer.end_group().err().expect("second reply lost");
        assert!(writer.stopped());
        assert!(matches!(failed.discard(held)?.as_slice(), [DecisionOutcome::Held(receipt)] if receipt.position == Position::Decision(1)));
        assert!(failed.discard(stationary)?.is_empty());
        let split = failed.discard(split)?;
        let [DecisionOutcome::Unknown(expected), DecisionOutcome::Unattempted(3)] = split.as_slice() else {
            panic!("expected an uncertain decision followed by an unsent record")
        };
        assert_eq!(failed.discard(tail)?, [DecisionOutcome::Unattempted(4)]);
        drop(writer);
        let reopened = JournalDirectory::open(dir(), Kind::Installation, ID, KEY)?;
        assert_eq!(reopened.end(), 2);
        assert_eq!(reopened.settle(*expected)?, Settlement::Held(Held(*expected)));
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn replies_belong_to_one_group_even_across_reopen_and_stationary_turns() -> io::Result<()> {
        type Reply = Result<Result<u64, bool>, ()>;
        let success: Reply = Ok(Ok(7));
        let recorded: Reply = Ok(Err(true));
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let writer = session(&mut local);
        let before = writer.database().cut();
        assert!(writer.begin_group());
        let turn = writer.begin_reply()?;
        assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?);
        assert!(writer.defer(turn, success).is_err());
        writer.flush()?;
        assert_eq!(writer.sequence(), 1);
        assert_eq!(writer.database().cut(), before);
        assert!(writer.finish_reply(success).is_err());
        let stale = writer.begin_reply()?;
        let turn = writer.begin_reply()?;
        assert!(writer.defer(stale, success).is_err());
        let lost = writer.defer(turn, success)?;
        let turn = writer.begin_reply()?;
        let refusal = writer.defer(turn, recorded)?;
        let turn = writer.begin_reply()?;
        let prior = writer.defer(turn, success)?;
        let turn = writer.begin_reply()?;
        let foreign = writer.defer(turn, success)?;
        drop(lost);
        let first = writer.end_group()?;
        assert_eq!(first.release(refusal)?, recorded);
        assert!(writer.begin_group());
        let turn = writer.begin_reply()?;
        let same = writer.defer(turn, success)?;
        let second = writer.end_group()?;
        assert!(second.release(prior).is_err());
        assert_eq!(second.release(same)?, success);
        drop(local);

        let mut local = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        let writer = session(&mut local);
        assert_eq!(writer.sequence(), 1);
        assert_eq!(writer.database().cut(), before);
        assert!(writer.begin_group());
        assert!(writer.end_group()?.release(foreign).is_err());
        assert!(writer.begin_group());
        let turn = writer.begin_reply()?;
        assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(19)))?);
        writer.flush()?;
        let pending = writer.defer(turn, recorded)?;
        writer.simulate_sync(0, true);
        assert!(writer.end_group().is_err());
        assert!(writer.stopped());
        assert!(!writer.begin_group());
        assert!(writer.begin_reply().is_err());
        assert!(writer.end_group().is_err());
        assert!(first.release(pending).is_err());
        drop(local);
        fs::remove_dir_all(path)
    }

    #[test]
    fn equal_database_and_cut_do_not_authorize_another_sessions_reply() -> io::Result<()> {
        let left_path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let right_path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut left = LocalDatabase::create(rtdb_local_log::Directory::new(&left_path), ID, KEY)?;
        let mut right = LocalDatabase::create(rtdb_local_log::Directory::new(&right_path), ID, KEY)?;
        assert_eq!(left.database().cut(), right.database().cut());
        assert!(session(&mut left).begin_group());
        assert!(session(&mut right).begin_group());
        let foreign = session(&mut left).begin_reply()?;
        let current = session(&mut right).begin_reply()?;
        assert!(session(&mut right).defer(foreign, ()).is_err());
        let pending = session(&mut right).defer(current, ())?;
        let completed = session(&mut left).end_group()?;
        assert!(completed.release(pending).is_err());
        drop(session(&mut right).end_group()?);
        drop((left, right));
        fs::remove_dir_all(left_path)?;
        fs::remove_dir_all(right_path)
    }

    #[test]
    fn only_a_detached_copy_can_add_a_child_to_a_journaled_database() -> io::Result<()> {
        use crate::memory::ForkShare;

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let branch = |db: &MemoryDatabase| db.fork([2; 16], db.cut().basis.position(), [7; 32], ForkShare::Branch(None));
        assert!(branch(local.database()).is_err());
        let _ = submit(&mut local);
        assert!(branch(local.database()).is_err());
        let snapshot = local.snapshot()?;
        let _child = branch(&snapshot).map_err(io::Error::other)?;
        local.checkpoint(|| Timestamp(3))?;
        drop(local);
        let reopened = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(4))?;
        assert!(branch(reopened.database()).is_err());
        assert_eq!(reopened.database().cut(), snapshot.cut());
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn receipt_origin_rejects_another_database_or_forged_time() {
        let mut local = LocalDatabase::memory(ID, KEY);
        let Evidence::Applied { mut head, .. } = submit(&mut local) else { panic!("expected application") };
        assert_eq!(local.database().recorded_cut(head), Some(local.database().cut()));
        assert!(MemoryDatabase::create([2; 16], KEY).recorded_cut(head).is_none());
        let own = head.cut.log;
        head.cut.log = LogId::of(DatabaseId([2; 16]));
        assert!(local.database().recorded_cut(head).is_none());
        head.cut.log = own;
        head.time = Some(Timestamp(2));
        assert!(local.database().recorded_cut(head).is_none());
        head.time = None;
        assert!(local.database().recorded_cut(head).is_none());
    }

    #[test]
    fn collected_family_prefix_still_allows_custody_after_restart() -> io::Result<()> {
        use crate::durable::{LocalFamily, transitions as source};
        use crate::memory::LocalClock;
        use rtdb_typed::{model::PLACE, submit::PutRow};
        use rtdb_domain::scope::ScopeTagColumn;
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let dir = || rtdb_local_log::Directory::new(&path);
        let mut family = LocalFamily::create(dir(), ID, &[9; 32], || Timestamp(1))?;
        let mut schema = request();
        let Some(Mutation::Define(def)) = schema.ops.pop() else { unreachable!() };
        let table = def.table.clone();
        schema.ops.push(Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: PLACE.into() } });
        let visibility = DecisionScope::unrestricted();
        family.transaction(|| Timestamp(2), |state| {
            state.create_root(ID, KEY)?;
            let (order, _) = state.submit(ID, &schema, [4; 32], &visibility, LocalClock::Logical)?;
            assert!(matches!(order, Ok(SubmitOrder::Settled(Evidence::Applied { .. }))));
            Ok(())
        })?;
        let tip = family.observe_source(ID, |owner| {
            complete(source::baseline(owner, vec![source::relation(&table, b"one")])).unwrap().publish(|tip, _| tip)
        })?;
        let put = Mutation::Put {
            table,
            row: PutRow {
                id: vec![2], place: b"one".to_vec(), units: std::collections::BTreeSet::from([vec![2]]),
                bound_debits: Default::default(), valid_from: None, valid_to: None, expires: None,
                columns: Default::default(),
            },
        };
        let body = Submit { retry_key: retry_key(2), ops: vec![put], ..request() };
        family.transaction(|| Timestamp(3), |state| {
            let (order, _) = state.submit(ID, &body, [4; 32], &visibility, LocalClock::Logical)?;
            assert!(matches!(order, Ok(SubmitOrder::Settled(Evidence::Applied { .. }))));
            Ok(())
        })?;
        family.transaction(|| Timestamp(4), |state| state.reclaim(ID, Version(2)))?;
        family.checkpoint()?;
        drop(family);
        let recovered = LocalFamily::open(dir(), ID, &[9; 32], || Timestamp(5))?;
        recovered.observe_source(ID, |owner| {
            assert!(matches!(complete(source::resume(owner, &tip, 2)), Ok(source::Continuation::Collected { floor: 2 })));
            assert!(source::with_closures(owner, &tip, |at, closed| at == 2 && closed.is_empty()).unwrap());
        })?;
        drop(recovered);
        fs::remove_dir_all(path)
    }

    #[test]
    fn population_refusal_retries_the_whole_suffix_after_restart() -> io::Result<()> {
        use crate::durable::{decisions::AttachmentJournal, transitions as source};
        use rtdb_derivation::population::{Failure, Input, Projection, Selection, maintain};
        use rtdb_typed::{model::PLACE, submit::PutRow};
        use rtdb_domain::scope::ScopeTagColumn;

        struct Count;
        impl Projection for Count {
            type Key = [u8; 32];
            type State = (i64, usize);
            type Output = Self::State;
            type Error = Failure;
            fn project(&self, row: &source::Record) -> Result<Self::Key, Failure> { Ok(row.key) }
            fn fold(&self, state: &mut Self::State, input: Input<Self::Key>) -> Result<(), Failure> {
                let weights = match input {
                    Input::Seed(rows) => rows,
                    Input::Correction(rows) => { state.1 += 1; rows }
                };
                state.0 += weights.values().sum::<i64>();
                Ok(())
            }
            fn result(&self, state: Self::State) -> Result<Self::Output, Failure> { Ok(state) }
        }

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&path)?;
        let source_dir = || rtdb_local_log::Directory::new(path.join("source"));
        let view_dir = || rtdb_local_log::Directory::new(path.join("view"));
        let mut db = LocalDatabase::create(source_dir(), ID, KEY)?;
        let mut journal = AttachmentJournal::create(view_dir(), [31; 16], [41; 32], &[])?;
        let mut schema = request();
        let Some(Mutation::Define(def)) = schema.ops.pop() else { unreachable!() };
        let table = def.table.clone();
        schema.ops.push(Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: PLACE.into() } });
        let access = DecisionScope::unrestricted();
        assert!(matches!(db.submit(&schema, [4; 32], &access, Timestamp(1))?, Ok(Evidence::Applied { .. })));
        let plan = |cut, limit| Selection {
            cut, scope: b"count/1", relations: vec![source::relation(&table, b"one")],
            max_keys: std::num::NonZeroUsize::new(limit).unwrap(),
        };
        let first = complete(maintain(&db, plan(db.current_cut()?, 1), &Count, &mut journal, None,
            |tip, state| { assert_eq!(state, (0, 0)); Ok(tip.clone()) })).unwrap();
        let generation = journal.generation();
        for (tag, place) in [(2, b"two"), (3, b"one"), (4, b"one")] {
            let put = Mutation::Put {
                table: table.clone(),
                row: PutRow {
                    bound_debits: Default::default(), id: vec![tag], place: place.to_vec(),
                    units: std::collections::BTreeSet::from([vec![tag]]), valid_from: None, valid_to: None,
                    expires: None, columns: Default::default(),
                },
            };
            let body = Submit { retry_key: retry_key(tag), ops: vec![put], ..request() };
            assert!(matches!(db.submit(&body, [4; 32], &access, Timestamp(tag.into()))?, Ok(Evidence::Applied { .. })));
        }
        assert!(matches!(complete(maintain(&db, plan(db.current_cut()?, 1), &Count, &mut journal,
            Some(&first), |_, _| -> Result<(), Failure> { panic!("released a partial count") })), Err(Failure::Budget)));
        assert_eq!(journal.generation(), generation);
        drop(journal);
        drop(db);

        let db = LocalDatabase::open(source_dir(), ID, KEY, || Timestamp(5))?;
        let mut journal = AttachmentJournal::open(view_dir(), [31; 16], [41; 32])?;
        let second = complete(maintain(&db, plan(db.current_cut()?, 2), &Count, &mut journal, Some(&first),
            |tip, state| {
                assert_eq!(state, (2, 3)); // includes the unselected turn
                Ok(tip.clone())
            })).unwrap();
        let generation = journal.generation();
        complete(maintain(&db, plan(db.current_cut()?, 2), &Count, &mut journal, Some(&second),
            |tip, state| { assert_eq!(tip, &second); assert_eq!(state, (2, 0)); Ok(()) })).unwrap();
        assert_eq!(journal.generation(), generation);
        drop(journal);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn archive_requires_exact_predecessor_and_keeps_empty_steps_after_restart() -> io::Result<()> {
        use crate::durable::transitions::{self as source, Edit};
        use crate::durable::decisions::AttachmentJournal;
        use rtdb_derivation::checkpoint::{self as derivation, Registration};
        use rtdb_typed::{model::PLACE, submit::{EraseUnits, PutRow}};
        use rtdb_domain::scope::ScopeTagColumn;
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let mut schema = request();
        let Some(Mutation::Define(def)) = schema.ops.pop() else { unreachable!() };
        let name = def.table.clone();
        schema.ops.push(Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: PLACE.into() } });
        let scope = DecisionScope::unrestricted();
        assert!(matches!(db.submit(&schema, [4; 32], &scope, Timestamp(1))?, Ok(Evidence::Applied { .. })));
        let tip = complete(source::baseline(&db, vec![source::relation(&name, b"one")])).unwrap().publish(|tip, rows| {
            assert!(rows.records.is_empty());
            tip
        });
        for (tag, place) in [(2, b"two"), (3, b"one")] {
            let put = Mutation::Put {
                table: name.clone(),
                row: PutRow {
                    bound_debits: Default::default(), id: vec![tag], place: place.to_vec(),
                    units: std::collections::BTreeSet::from([vec![tag]]), valid_from: None, valid_to: None, expires: None,
                    columns: Default::default(),
                },
            };
            let body = Submit { retry_key: retry_key(tag), ops: vec![put], ..request() };
            assert!(matches!(db.submit(&body, [4; 32], &scope, Timestamp(tag.into()))?, Ok(Evidence::Applied { .. })));
        }
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(4))?;
        let mut wrong = tip.clone();
        wrong.digest = [0; 32];
        assert!(complete(source::suffix(&db, &wrong, 3)).is_err());
        let last = complete(source::suffix(&db, &tip, 3)).unwrap().publish(|last, turns| {
            assert_eq!(last.position, 3);
            let [silent, changed] = turns.as_slice() else { panic!("missing step") };
            assert!(silent.edits.is_empty());
            let [Edit::Put { after: record, before: None }] = changed.edits.as_slice() else { panic!("missing put") };
            assert_eq!(source::decode(&record.bytes).unwrap().place, b"one");
            last
        });
        assert_eq!(last.dependencies, std::collections::BTreeSet::from([source::unit_id(&[3])]));
        let snapshot = db.snapshot()?;
        source::with_member(&snapshot, |member| {
            let base = complete(source::baseline(member, last.relations.clone())).unwrap();
            base.publish(|member_tip, rows| {
                assert_eq!(member_tip.dependencies, last.dependencies);
                assert_eq!(member_tip.ancestry, last.ancestry);
                assert_eq!(rows.records.len(), 1);
            });
            assert!(matches!(complete(source::resume(member, &last, 3)), Ok(source::Continuation::Replaced)));
        });
        let mut other = last.clone();
        other.writer[0] ^= 1;
        assert!(matches!(complete(source::resume(&db, &other, 3)), Ok(source::Continuation::Replaced)));
        let private = path.with_extension("view");
        let dir = || rtdb_local_log::Directory::new(&private);
        let mut journal = AttachmentJournal::create(dir(), [31; 16], [41; 32], &[])?;
        use rtdb_typed::replication::{Continuation, observation::{Observation, Request}};
        let mut loan = derivation::guard_journal(&db, &mut journal).unwrap();
        let initial = loan.view().generation();
        assert!(complete(loan.with_capture(Request::Standing, |_, _| -> () {
            panic!("a vacant retirement observation cannot issue a general publication window")
        })).is_err());
        let resume = Request::Resume { prior: last.clone(), through: Some(3) };
        complete(loan.with_capture(resume, |capture, mut window| {
            let Observation::Resumed(Continuation::Current(tip)) = capture.observation else {
                panic!("expected a current observation")
            };
            derivation::checkpoint(&mut window, None, &tip, b"private").unwrap();
            window.release(|| Ok::<_, ()>(())).unwrap().unwrap();
        })).unwrap();
        assert!(loan.retire_vacant_local(b"unused").is_err());
        assert_eq!(loan.view().generation(), initial + 1);
        drop(journal);
        for (tag, unit) in [(4u8, 2u8), (5, 3)] {
            let erase = Mutation::Erase(EraseUnits {
                units: std::collections::BTreeSet::from([vec![unit]]),
                permit: [tag; 32], hold: None, requested_at: None,
            });
            let body = Submit { retry_key: retry_key(tag), ops: vec![erase], ..request() };
            db.submit(&body, [4; 32], &scope, Timestamp(tag.into()))?.unwrap();
            if tag == 4 {
                assert!(matches!(complete(source::resume(&db, &last, 4)), Ok(source::Continuation::Changes(_))));
                let mut journal = AttachmentJournal::open(dir(), [31; 16], [41; 32])?;
                assert!(derivation::reconcile(&db, &mut journal).unwrap().is_none());
                assert!(matches!(derivation::inspect(&journal)?, Registration::Active { image, .. } if image == b"private"));
            }
        }
        drop(db);
        let db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(6))?;
        assert!(matches!(complete(source::resume(&db, &last, 5)),
            Ok(source::Continuation::Invalidated { closed }) if closed == last.dependencies));
        let mut journal = AttachmentJournal::open(dir(), [31; 16], [41; 32])?;
        let proof = derivation::reconcile(&db, &mut journal).unwrap().unwrap();
        assert_eq!(proof.predecessor, last.digest);
        drop(journal);
        let mut journal = AttachmentJournal::open(dir(), [31; 16], [41; 32])?;
        assert_eq!(derivation::reconcile(&db, &mut journal).unwrap(), Some(proof));
        assert!(matches!(derivation::inspect(&journal)?, Registration::Retired(e) if e == proof));
        drop(journal);
        drop(db);
        std::fs::remove_dir_all(private)?;
        std::fs::remove_dir_all(path)
    }

    #[test]
    fn one_expiry_turn_survives_wal_and_checkpoint_and_skips_a_renewal() -> io::Result<()> {
        use rtdb_typed::{model::Value, submit::{Instant, PutRow, Term, SWEEP_PAGE_SIZE}};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let mut schema = request();
        let [Mutation::Define(table)] = schema.ops.as_mut_slice() else { unreachable!() };
        table.expires = true;
        let name = table.table.clone();
        let put = |id, until| Mutation::Put {
            table: name.clone(),
            row: PutRow {
                bound_debits: Default::default(), id: vec![id], place: b"one".to_vec(),
                units: Default::default(), valid_from: None, valid_to: None, expires: Some(Instant::At(until)),
                columns: [("text".into(), Term::Value(Value::Utf8("due".into())))].into(),
            },
        };
        let scope = DecisionScope::unrestricted();
        for (i, body) in [
            schema,
            // One renewal leaves one more due row than a single page can hold.
            Submit { retry_key: retry_key(2), ops: (0..=SWEEP_PAGE_SIZE as u8 + 1).map(|id| put(id, 10)).collect(), ..request() },
            Submit { retry_key: retry_key(3), ops: vec![put(0, 20)], ..request() },
        ].iter().enumerate() {
            assert!(matches!(db.submit(body, [4; 32], &scope, Timestamp(i as i64 + 1))?, Ok(Evidence::Applied { .. })));
        }
        let idle = db.sweep_expired(Timestamp(9), [0; 24])?.unwrap();
        assert!(idle.cut.is_none());
        assert_eq!(idle.next, Some(Timestamp(10)));
        let first = db.sweep_expired(Timestamp(10), [4; 24])?.unwrap();
        assert!(first.cut.is_some());
        assert_eq!(first.next, Some(Timestamp(10)));
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert_eq!(db.sweep_expired(Timestamp(10), [5; 24])?.unwrap().next, Some(Timestamp(20)));
        db.checkpoint(|| Timestamp(100))?;
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert_eq!(db.snapshot()?.next_expiry(), Some(Timestamp(20)));
        assert!(db.sweep_expired(Timestamp(19), [6; 24])?.unwrap().cut.is_none());
        assert_eq!(db.sweep_expired(Timestamp(20), [7; 24])?.unwrap().next, None);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn mixed_retry_compares_the_terminal_suffix_after_reopen() -> io::Result<()> {
        use rtdb_typed::submit::{EraseUnits, HistoryWindow, WindowSide};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let mut input = request();
        input.within = Some(HistoryWindow::Before(Timestamp(10)));
        input.ops.insert(0, Mutation::Erase(EraseUnits {
            units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None,
        }));
        let issue = |db: &mut LocalDatabase, body: &Submit| {
            db.submit(body, [4; 32], &DecisionScope::unrestricted(), Timestamp(10))
        };
        let decided = Ok(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late)));
        assert_eq!(issue(&mut db, &input)?, decided);
        let cut = db.snapshot()?.cut();
        drop(db);
        let mut reopened = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        input.ops.swap(0, 1);
        assert_eq!(issue(&mut reopened, &input)?, decided);
        reopened.checkpoint(|| Timestamp(100))?;
        drop(reopened);
        let mut reopened = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert_eq!(issue(&mut reopened, &input)?, decided);
        input.ops.pop();
        assert_eq!(issue(&mut reopened, &input)?, Err(Refusal::KeyConflict));
        assert_eq!(reopened.snapshot()?.cut(), cut);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn memory_wal_and_checkpoint_retain_the_same_cut_and_retry() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100)).is_err());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        assert!(LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY).is_err());
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100)).is_err());
        let mut memory = LocalDatabase::memory(ID, KEY);
        let _ = submit(&mut memory);
        let _ = submit(&mut db);
        let cut = memory.snapshot()?.cut();
        assert_eq!(cut.basis.version(), Version(1));
        assert_eq!(db.snapshot()?.cut(), cut);
        drop(db);
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), [2; 16], KEY, || Timestamp(100)).is_err());
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, [8; 32], || Timestamp(100)).is_err());
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert!(!suffix(&mut db)?.is_empty());
        assert_eq!(db.snapshot()?.cut(), cut);
        let raised = db.reclaim(Version(1))?.unwrap();
        assert_eq!(raised.floor, cut);
        assert!(raised.clamp.is_none());
        db.checkpoint(|| Timestamp(100))?;
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert!(suffix(&mut db)?.is_empty());
        let _ = submit(&mut db);
        assert_eq!(db.snapshot()?.cut(), cut);
        drop(db);
        assert_eq!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?.snapshot()?.cut(), cut);
        fs::remove_dir_all(path)
    }

    #[test]
    fn live_and_replayed_projections_share_sequence_cut_and_disposition() -> io::Result<()> {
        use crate::durable::{Installed, Recovery, SubmissionKind, Transition};

        struct Seen {
            steps: Vec<(Transition, Option<SubmissionKind>)>,
        }
        impl Recovery for Seen {
            type Error = io::Error;
            fn checkpoint_host_bytes(&self) -> io::Result<usize> { Ok(0) }
            fn project(&mut self, db: &MemoryDatabase, step: Transition, effect: Installed, host: &[u8]) -> io::Result<()> {
                assert_eq!(step.after(), db.cut());
                let kind = match effect {
                    Installed::Submission { decision, .. } => {
                        assert_eq!(host, b"custody");
                        assert_eq!(decision.cut(), step.after());
                        assert_eq!(db.recorded_cut(decision.record().head()), Some(step.after()));
                        Some(decision.kind())
                    }
                    Installed::Stationary => {
                        assert!(host.is_empty());
                        None
                    }
                    _ => panic!("unexpected recovered decision"),
                };
                self.steps.push((step, kind));
                Ok(())
            }
        }

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let before = local.database().cut();
        let request = request();
        let visibility = DecisionScope::unrestricted();
        let fresh = request.prepare_local(false, false).unwrap();
        let writer = session(&mut local);
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: before, prepared: &fresh, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, versions: None,
        };
        let applied = writer.submit(input, |decision| Ok(Projection {
            retention: crate::memory::RetentionPolicy::Keep,
            checkpoint_host_bytes: 0,
            metadata: b"custody".to_vec(),
            value: decision.kind(),
        }))?.expect("no version premise");
        let (kind, _) = applied.projection.expect("first submission");
        assert_eq!(kind, SubmissionKind::Applied { erased: false });
        assert_eq!(applied.transition.before(), before);
        assert_eq!(applied.transition.sequence(), Some(1));
        let current = writer.database().cut();
        assert_eq!(applied.transition.after(), current);

        // A replay carries a pending clock with no fresh submission frame.
        writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?;
        let replay = request.prepare_local(false, true).unwrap();
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: current, prepared: &replay, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(17), witness: None, cover: None, lease: None, versions: None,
        };
        let retry = writer.submit::<()>(input, |_| panic!("duplicate projection"))?
            .expect("no version premise");
        assert!(retry.projection.is_none());
        assert_eq!(retry.transition.sequence(), Some(2));
        assert_eq!(retry.transition.before(), current);
        assert_eq!(retry.transition.after(), current);
        drop(local);

        let mut seen = Seen { steps: Vec::new() };
        let log = OpenLog::open(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let reopened = recover(log, ID, KEY, &mut seen, || Ok(Timestamp(100)))?;
        assert_eq!(reopened.sequence(), 2);
        assert_eq!(seen.steps, vec![(applied.transition, Some(kind)), (retry.transition, None)]);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn replay_preparation_never_admits_a_fresh_slot_and_the_host_cannot_publish_half_a_turn() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let original = local.database().cut();
        let request = request();
        let visibility = DecisionScope::unrestricted();
        let writer = session(&mut local);
        let replay = request.prepare_local(false, true).unwrap();
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: original, prepared: &replay, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, versions: None,
        };
        let rejected = writer.submit::<()>(input, |_| panic!("unadmitted turn"))?
            .expect("no version premise");
        assert!(matches!(rejected.answer, SubmitOrder::Refused(Refusal::EvidenceUnavailable)));
        assert_eq!(writer.sequence(), 0);
        let fresh = request.prepare_local(false, false).unwrap();
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: original, prepared: &fresh, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, versions: None,
        };
        let mut unrelated = MemoryDatabase::create([7; 16], KEY);
        let wrong_predecessor = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: original, prepared: &fresh, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, versions: None,
        };
        let before = unrelated.cut();
        assert!(matches!(wrong_predecessor.order(&mut unrelated),
            Ok((SubmitOrder::Refused(Refusal::EvidenceUnavailable), None))));
        assert_eq!(unrelated.cut(), before);
        let failed = writer.submit::<()>(input, |decision| {
            assert_eq!(decision.record().head().cut.through, Version(1));
            Err(io::Error::other("projection cancelled"))
        });
        assert!(failed.is_err());
        assert_eq!(writer.sequence(), 0);
        assert_eq!(local.database().cut(), original);
        let applied = submit(&mut local);
        drop(local);
        let mut reopened = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert_eq!(submit(&mut reopened), applied);
        assert_eq!(session(&mut reopened).sequence(), 1);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn a_clock_entry_keeps_no_row_image_and_retries_with_no_change_do_not_write() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let _ = submit(&mut db);
        let complete = suffix(&mut db)?;
        let _ = submit(&mut db);
        assert_eq!(suffix(&mut db)?, complete);
        db.checkpoint(|| Timestamp(100))?;
        db.witness_time(Timestamp(17))?;
        let witness = suffix(&mut db)?;
        assert!(!witness.is_empty());
        assert!(!witness.windows(5).any(|bytes| bytes == b"items"));
        db.witness_time(Timestamp(16))?;
        assert_eq!(suffix(&mut db)?, witness);
        let snapshot = db.snapshot()?.export_full_snapshot_bytes().map_err(io::Error::other)?;
        assert!(witness.len() < snapshot.len());
        drop(db);
        let reopened = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert_eq!(reopened.snapshot()?.export_full_snapshot_bytes().map_err(io::Error::other)?, snapshot);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    fn replace_session(path: &std::path::Path) -> io::Result<LocalDatabase> {
        // Without the session lock the head register alone says who the writer is.
        fs::remove_file(path.join("session.lock"))?;
        LocalDatabase::open(rtdb_local_log::Directory::new(path), ID, KEY, || Timestamp(0))
    }

    #[test]
    fn takeover_during_a_stationary_register_fences_its_reply_and_cached_cut() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut first = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let cut = first.snapshot()?.cut();
        assert_eq!(first.current_cut()?, cut);
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(0)).is_err());
        assert_eq!(first.current_cut()?, cut);
        let mut second = None;
        let reply = first.register(|db| {
            second = Some(replace_session(&path).unwrap());
            Ok(db.cut())
        });
        assert!(reply.is_err());
        assert!(first.current_cut().is_err());
        assert!(first.tip().is_err());
        assert!(first.checkpoint_due().is_err());
        let second = second.unwrap();
        assert_eq!(second.current_cut()?, cut);
        drop((first, second));
        fs::remove_dir_all(path)
    }

    #[test]
    fn a_witnessed_retry_never_inherits_a_previous_barrier() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut writer = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let submit = |writer: &mut LocalDatabase| {
            writer.submit_witnessed(&request(), [4; 32], &DecisionScope::unrestricted(), Timestamp(1))
        };
        let first = submit(&mut writer)?;
        assert_eq!(first.held, Some(writer.tip()?));
        let retry = submit(&mut writer)?;
        assert_eq!(retry.outcome, first.outcome);
        assert_eq!(retry.held, None);
        assert_eq!(first.held, Some(writer.tip()?));
        drop(writer);
        fs::remove_dir_all(path)
    }

    #[test]
    fn only_a_capacity_refusal_can_promise_a_smaller_turn_will_fit() {
        let mut writer = LocalDatabase::memory(ID, KEY);
        let issue = |writer: &mut LocalDatabase, error| writer.submission(|_| Err(error), |reply, _| reply);
        let full = io::ErrorKind::FileTooLarge;
        assert!(matches!(issue(&mut writer, full.into()), Err(SubmissionFailure::Storage(_))));
        assert!(matches!(issue(&mut writer, io::Error::new(full, Capacity)), Err(SubmissionFailure::TooLarge)));
        let refused = SubmissionFailure::Refused(LogRefusal::NotSent);
        assert!(matches!(issue(&mut writer, refused.into()), Err(SubmissionFailure::Refused(LogRefusal::NotSent))));
    }

    #[test]
    fn takeover_after_publication_withholds_the_reply_and_preserves_the_receipt() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut first = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let mut replacement = None;
        let reply = first.submission(|writer| {
            let order = writer.order(&request(), [4; 32], &DecisionScope::unrestricted(), Timestamp(1), None, None)?;
            let SubmitOrder::Settled(evidence) = &order else { panic!("expected settled submission") };
            replacement = Some((replace_session(&path)?, evidence.clone()));
            Ok(order)
        }, |reply, _| reply);
        let Err(SubmissionFailure::Withheld { held: Some(held), .. }) = reply else { panic!("missing held barrier") };
        let (mut second, decided) = replacement.unwrap();
        assert_eq!(held, second.tip()?);
        assert_eq!(submit(&mut second), decided);
        assert_eq!(session(&mut second).sequence(), 1);
        drop((first, second));
        fs::remove_dir_all(path)
    }

    #[test]
    fn a_failed_stationary_barrier_fences_the_writer_and_its_handles() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let _ = submit(&mut db);
        session(&mut db).simulate_sync(1, true);
        assert!(db.witness_time(Timestamp(10)).is_err());
        assert!(db.snapshot().is_err());
        assert!(db.current_cut().is_err());
        assert!(db.tip().is_err());
        assert!(db.checkpoint_due().is_err());
        assert!(db.erase_status(&[0; 16]).is_err());
        assert!(db.witness_time(Timestamp(11)).is_err());
        assert!(db.checkpoint(|| Timestamp(100)).is_err());
        drop(db);
        let mut reopened = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        reopened.witness_time(Timestamp(11))?;
        assert_eq!(reopened.snapshot()?.storage_witness(), Some(Timestamp(11)));
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn witnessed_windows_agree_in_memory_and_across_journal_and_checkpoint() -> io::Result<()> {
        use crate::memory::{CollectionPace, RetentionPolicy};
        use rtdb_history::history_pin::{FloorClamp, FloorHolder};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let policy = RetentionPolicy::Window { micros: 10, pace: CollectionPace::Through };
        for mut db in [LocalDatabase::memory(ID, KEY), LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?] {
            db.witness_time(Timestamp(0))?;
            let _ = submit(&mut db);
            let cursor = ChangeCursor::Commit(Version(1));
            let pin = db.enroll_cursor(cursor, 3, b"reader", Timestamp(2), None)?.unwrap();
            db.witness_time(Timestamp(10))?;
            assert_eq!(db.reclaim_window(policy)?.unwrap().floor.basis.version(), Version(0));
            db.witness_time(Timestamp(12))?;
            let raised = db.reclaim_window(policy)?.unwrap();
            assert_eq!(raised.floor.basis.version(), Version(1));
            assert_eq!(raised.clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: 1 }));
            assert_eq!(db.snapshot()?.retention_target(policy), pin.enrollment());
        }
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(0))?;
        assert_eq!(db.snapshot()?.retained_floor(), Version(1));
        assert_eq!(db.snapshot()?.storage_witness(), Some(Timestamp(12)));
        db.checkpoint(|| Timestamp(12))?;
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(0))?;
        assert_eq!(db.reclaim_window(policy)?.unwrap().clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: 1 }));
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn cursor_clamp_survives_reopen_until_the_same_enrollment_is_released() -> io::Result<()> {
        use rtdb_history::history_pin::{FloorClamp, FloorHolder};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let _ = submit(&mut db);
        let cursor = ChangeCursor::Commit(Version(1));
        let pin = db.enroll_cursor(cursor, 3, b"reader", Timestamp(2), None)?.unwrap();
        let enrolled = pin.enrollment();
        let expected = Some(FloorClamp { holder: FloorHolder::Hold, at: 1 });
        assert_eq!(db.reclaim(enrolled)?.unwrap().clamp, expected);
        db.checkpoint(|| Timestamp(100))?;
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        let mut replay = db.enroll_cursor(cursor, 3, b"reader", Timestamp(3), None)?.unwrap();
        assert_eq!(replay.enrollment(), enrolled);
        assert!(db.advance_cursor_pin(&mut replay, ChangeCursor::Commit(Version(0)), Timestamp(3))?.is_err());
        assert_eq!(replay.enrollment(), enrolled);
        assert_eq!(db.reclaim(enrolled)?.unwrap().clamp, expected);
        db.release_cursor_pin(replay, Timestamp(4))?.unwrap();
        assert_eq!(db.reclaim(enrolled)?.unwrap().clamp, None);
        drop(db);
        fs::remove_dir_all(path)
    }

    fn complete<F: std::future::Future>(future: F) -> F::Output {
        use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};
        match pin!(future).as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("the memory source has no outstanding effects"),
        }
    }

    #[test]
    fn recorded_answer_guards_survive_wal_replay_and_checkpoint() -> io::Result<()> {
        use rtdb_typed::{
            filter::{Predicate, ValidSelect}, model::Value, query::Shape, submit::{PutRow, Term},
        };
        let table = TableName::new("app", "items").unwrap();
        let queries = [Query {
            predicate: Predicate {
                table: table.clone(), places: [b"one".to_vec()].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None,
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        }];
        for checkpoint in [false, true] {
            let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
            let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
            assert!(matches!(submit(&mut db), Evidence::Applied { .. }));
            db.checkpoint(|| Timestamp(100))?;
            let scope = ScopeFilter::Unrestricted;
            let inline = ReadOptions { witness: AnswerWitness::Inline, ..Default::default() };
            let writer = session(&mut db);
            assert!(complete(writer.database().read(&queries, None, &scope, 1 << 20, Timestamp(2), None)).is_err());
            assert!(writer.begin_group());
            assert!(complete(writer.read_with_options(
                &queries, None, &scope, 1 << 20, ReadOptions::default(), Timestamp(2), None,
            )).is_err());
            drop(writer.end_group()?);
            let page = complete(db.read_with_options(&queries, None, &scope, 1 << 20, inline, Timestamp(2), None))?.unwrap();
            assert!(matches!(db.admit_read(&page)?.unwrap(), LocalRead::Durable(receipt) if receipt.cut() == page.cut));
            let detached = db.snapshot()?;
            assert_eq!(detached.admit_read(&page).unwrap().cut(), page.cut);
            assert!(page.recorded_answers.is_empty());
            assert_eq!(suffix(&mut db)?.len(), 0);
            let page = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(2), None))?.unwrap();
            let answer = page.recorded_answers.into_iter().next().flatten().unwrap();
            assert!(suffix(&mut db)?.len() > 0);
            if checkpoint { db.checkpoint(|| Timestamp(100))?; }
            drop(db);
            let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
            assert_eq!(db.snapshot()?.cut(), page.cut);
            let guarded = Submit {
                retry_key: retry_key(2), guards: vec![answer.guard()],
                ops: vec![Mutation::Put { table: table.clone(), row: PutRow {
                    bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(),
                    units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: [("text".into(), Term::Value(Value::Utf8("first".into())))].into(),
                } }],
                ..request()
            };
            let decision = db.submit(&guarded, [4; 32], &DecisionScope::unrestricted(), Timestamp(3))?.unwrap();
            assert!(matches!(decision, Evidence::Applied { .. }));
            let writer = session(&mut db);
            writer.simulate_sync(0, true);
            assert!(complete(writer.read_with_options(
                &queries, None, &scope, 1 << 20, ReadOptions::default(), Timestamp(4), None,
            )).is_err());
            assert!(writer.stopped());
            drop(db);
            fs::remove_dir_all(path)?;
        }
        Ok(())
    }

    #[test]
    fn in_place_deadline_firing_survives_reopen_without_a_new_commit() -> io::Result<()> {
        use rtdb_history::row_deadline::{Edit, RowRange};
        use rtdb_typed::{model::Value, submit::{Key, PutRow, RowDeadlineAddress, RowDeadlineEdit, Term}};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let _ = submit(&mut db);
        let table = TableName::new("app", "items").unwrap();
        let reference = table.table_ref();
        let request = Submit {
            retry_key: retry_key(2),
            ops: vec![
                Mutation::Put { table, row: PutRow {
                    bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(),
                    units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: [("text".into(), Term::Value(Value::Utf8("due".into())))].into(),
                } },
                Mutation::RowDeadline(RowDeadlineEdit {
                    address: RowDeadlineAddress {
                        key: Key { table: reference.clone(), bytes: rtdb_value::place::row_key(b"one", &[1]).into() },
                        role: "expire".into(),
                    },
                    edit: Edit::Set { at_micros: 4 },
                }),
            ],
            ..request()
        };
        let Evidence::Applied { row_deadlines, .. } = db.submit(
            &request, [4; 32], &DecisionScope::unrestricted(), Timestamp(2),
        )?.unwrap() else { panic!("expected armed deadline") };
        let event = row_deadlines[0].armed.unwrap().event_id;
        let cut = db.snapshot()?.cut();
        db.checkpoint(|| Timestamp(100))?;
        db.fire_due_deadlines(Timestamp(4))?.unwrap();
        drop(db);
        let db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        let read = db.snapshot()?;
        assert_eq!(read.cut(), cut);
        let rows = RowRange { table: Some(&reference), start: &[], end: None };
        let fired = read.fired_deadlines(rows, None, 1).unwrap();
        assert_eq!(fired[0].slot.armed.event_id, event);
        assert_eq!(fired[0].slot.fired_at_micros, 4);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn purge_waits_for_keeper_retirement_even_after_replay() -> io::Result<()> {
        use rtdb_typed::{model::Value, purge::ErasureState, submit::{EraseUnits, PutRow, Term}};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let _ = submit(&mut db);
        let units = std::collections::BTreeSet::from([b"unit/person".to_vec()]);
        let put = Mutation::Put {
            table: TableName::new("app", "items").unwrap(),
            row: PutRow {
                bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(),
                units: units.clone(), valid_from: None, valid_to: None, expires: None,
                columns: [("text".into(), Term::Value(Value::Utf8("person".into())))].into(),
            },
        };
        let visibility = DecisionScope::unrestricted();
        db.submit(&Submit { retry_key: retry_key(2), ops: vec![put], ..request() }, [4; 32], &visibility, Timestamp(2))?.unwrap();
        db.checkpoint(|| Timestamp(100))?;
        let erase = Mutation::Erase(EraseUnits { units, permit: [1; 32], hold: None, requested_at: None });
        let Evidence::Applied { erasures, .. } = db.submit(
            &Submit { retry_key: retry_key(3), ops: vec![erase], ..request() }, [4; 32], &visibility, Timestamp(3),
        )?.unwrap() else { panic!("erase should apply") };
        let id = &erasures[0];
        let head = db.snapshot()?.cut().basis.version();
        db.reclaim(head)?.unwrap();
        assert!(matches!(db.snapshot()?.erase_status(id).unwrap(), ErasureState::Purged { .. }));
        assert!(matches!(db.erase_status(id)?.unwrap(), ErasureState::Pending { .. }));
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100))?;
        assert!(matches!(db.erase_status(id)?.unwrap(), ErasureState::Pending { .. }));
        db.checkpoint(|| Timestamp(100))?;
        let published = db.erase_status(id)?.unwrap();
        let ErasureState::Purged { observed, evidence, .. } = &published else { panic!("the covered objects are retired") };
        assert_eq!(*observed, Timestamp(100));
        assert_eq!(evidence.record_at(), Some(Timestamp(100)));
        drop(db);
        let db = LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || panic!("the WAL already dated the barrier"))?;
        assert_eq!(db.erase_status(id)?.unwrap(), published);
        // Reinstall the undated root in an isolated keeper to model interruption
        // after prefix retirement but before the stationary receipt.
        let Storage::Durable { journal } = &db.storage else { unreachable!() };
        let (_, image) = journal.log.file.log.root();
        let restored = Restored::read(FORMAT, image, Opening::Independent { id: ID, key: KEY })?;
        let replica = path.join("interrupted");
        let initial = snapshot_bytes(FORMAT, &restored.database, 0)?;
        let tip = Tip::birth(restored.database.cut().basis.version());
        drop(CreateLog::create(rtdb_local_log::Directory::new(&replica), ID, KEY, tip, &initial)?);
        drop(db);
        let mut db = LocalDatabase::open(rtdb_local_log::Directory::new(&replica), ID, KEY, || Timestamp(200))?;
        let repaired = db.erase_status(id)?.unwrap();
        assert!(matches!(&repaired, ErasureState::Purged { observed: Timestamp(200), .. }));
        db.checkpoint(|| panic!("an older receipt must not be redated"))?;
        drop(db);
        let db = LocalDatabase::open(rtdb_local_log::Directory::new(&replica), ID, KEY, || panic!("the checkpoint retained the original date"))?;
        assert_eq!(db.erase_status(id)?.unwrap(), repaired);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn corrupt_frames_and_missing_files_are_never_reset() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(rtdb_local_log::Directory::new(&path), ID, KEY)?;
        let _ = submit(&mut db);
        drop(db);
        let reopen = || OpenLog::open(rtdb_local_log::Directory::new(&path), ID, KEY)?.replay(&mut |_| Ok(()))?.activate();
        let mut log = reopen()?;
        let tip = log.tip();
        log.append(Decision::new(tip, DecisionKind::Submit, Version(tip.version.0 + 1), b"invalid typed frame").unwrap()).unwrap();
        assert!(matches!(log.barrier(), Settled::Held(held) if held.sequence == 2));
        drop(log);
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100)).is_err());
        assert_eq!(reopen()?.tip().sequence, 2);
        fs::remove_dir_all(path.join("log"))?;
        assert!(LocalDatabase::open(rtdb_local_log::Directory::new(&path), ID, KEY, || Timestamp(100)).is_err());
        fs::remove_dir_all(path)
    }
}
