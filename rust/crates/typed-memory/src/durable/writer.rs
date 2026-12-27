//! One passive incremental writer per independent database. Its owner serializes turns and
//! withholds replies until the group barrier. The engine is the sole interpreter of WAL effects.
use std::{collections::BTreeMap, io, sync::Arc};
use rtdb_typed::{purge::ErasureState, submit::{Evidence, Head, Mutation, Submit}};
use bincode::Options as _;
use {rtdb_frame_evidence::frame_header::DecisionKind, rtdb_history::history_pin::RaisedFloor};
use rtdb_value::codec::{image, read_image};
use rtdb_typed::{generation_floor::GenerationLease, reservation::Order, submit::PreparedSubmission};
use {rtdb_value::{coord::{Cut, DatabaseId, LogId, TimedCut, Version}, error::Anomaly, hash::Digest, timestamp::Timestamp}, rtdb_domain::{table_versions::{VersionExpectation, VersionRefusal}, scope::DecisionScope, lapse::WitnessedLower}};

use crate::memory::{DecidedSubmit, MemoryDatabase, MemoryRead, SubmitOrder};
use super::{Stamp, invalid, wal::{FinishError, Log, Medium, Stop}};
use super::stored::{InvalidDecision, checked_kind};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_w42_step;
use writer_step::{Judged, Owed, ReplyPath};
use writer_w42_step::Publication;

type Collection = RaisedFloor<TimedCut>;

/// Only admission can promise that this effect was refused for capacity.
/// A storage failure can carry the same OS error kind after publication.
#[derive(Debug)]
pub(super) struct Capacity;

impl std::fmt::Display for Capacity {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("the decision or its checkpoint exceeds the admitted limit")
    }
}

impl std::error::Error for Capacity {}

/// One single-writer request. The caller has already folded its physical
/// witness, if any. A logical fixture can also advance time after a commit.
pub struct LocalSubmission<'a> {
    pub(crate) authority: crate::memory::family::register::Mutation,
    pub(crate) predecessor: TimedCut,
    pub(crate) prepared: &'a PreparedSubmission<'a>,
    pub(crate) principal: Digest,
    pub(crate) visibility: &'a DecisionScope,
    pub(crate) stamp: Timestamp,
    pub(crate) witness: Option<WitnessedLower>,
    pub(crate) cover: Option<u64>,
    pub(crate) lease: Option<&'a GenerationLease>,
    pub(crate) versions: Option<&'a VersionExpectation>,
}

impl<'a> LocalSubmission<'a> {
    pub fn prepared(&self) -> &'a PreparedSubmission<'a> { self.prepared }
    pub fn witness(&self) -> Option<WitnessedLower> { self.witness }

    /// The volatile path judges directly against the shared family ledger.
    /// Its projection sees the same checked decision as WAL publication and recovery.
    pub fn volatile(self, db: &mut MemoryDatabase)
        -> io::Result<Result<(SubmitOrder, Option<(Submission, Transition)>), VersionRefusal>>
    {
        let before = db.cut();
        let ordered = self.order(db);
        match ordered {
            Ok((answer, Some(record))) => {
                let decision = Submission::checked(record, &answer, db.cut(), db.local_head_digest())?;
                let step = Transition::submission(before, db.cut(), None)?;
                Ok(Ok((answer, Some((decision, step)))))
            }
            other => {
                db.unchanged_since(before)?;
                Ok(other.map(|(answer, _)| (answer, None)))
            }
        }
    }

    /// Consume the one-shot handoff. No public constructor or field can
    /// replace its request, time, admission policy or predecessor.
    /// Volatile family members must decide against their shared ledger.
    pub(crate) fn order(self, db: &mut MemoryDatabase) -> Result<(SubmitOrder, Option<DecidedSubmit>), VersionRefusal> {
        if self.authority.require(db).is_err() {
            return Ok((SubmitOrder::Refused(rtdb_typed::submit::Refusal::EvidenceUnavailable), None));
        }
        self.order_admitted(db)
    }

    fn order_admitted(self, db: &mut MemoryDatabase) -> Result<(SubmitOrder, Option<DecidedSubmit>), VersionRefusal> {
        if db.cut() != self.predecessor {
            return Ok((SubmitOrder::Refused(rtdb_typed::submit::Refusal::EvidenceUnavailable), None));
        }
        let at = db.submission_time(self.stamp, self.witness);
        db.submit_ordered_recording(
            self.prepared, self.principal, self.visibility, at, &Order::default(), self.cover, self.lease, self.versions,
        )
    }
}

/// A host may project a native record and supply its retention policy.
/// Only RTDB can create, install or publish the corresponding decision.
pub struct Projection<T> {
    pub retention: crate::memory::RetentionPolicy,
    /// Upper bound on the entire checkpoint projection after this decision,
    /// including changes in fixed metadata during subsequent collection.
    pub checkpoint_host_bytes: usize,
    pub metadata: Vec<u8>,
    pub value: T,
}

/// Only the native interpreter decides whether a record carries an applied
/// batch or a recorded refusal. A replay of an old receipt takes no new step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmissionKind {
    Applied { erased: bool },
    RecordedRefusal,
}

pub struct Submission {
    digest: [u8; 32],
    cut: TimedCut,
    record: DecidedSubmit,
    kind: SubmissionKind,
}

impl Submission {
    fn checked(record: DecidedSubmit, answer: &SubmitOrder, after: TimedCut, digest: [u8; 32]) -> io::Result<Self> {
        let (head, kind) = match answer {
            SubmitOrder::RecordedRefusal { head, .. } => (*head, SubmissionKind::RecordedRefusal),
            SubmitOrder::Settled(Evidence::Applied { head, batch_digest, erasures, .. }) => {
                require!(batch_digest == record.fingerprint(), "submitted fingerprint mismatch");
                (*head, SubmissionKind::Applied { erased: writer_w29_step::erases_payload(erasures.len()) })
            }
            _ => return Err(invalid("unrecorded answer on a submitted decision")),
        };
        require!(writer_w29_step::recorded_at_head(record.head() == head, receipt_cut(after, head) == Some(after)), "submitted head mismatch");
        Ok(Self { cut: after, record, kind, digest })
    }

    pub fn cut(&self) -> TimedCut { self.cut }
    pub fn digest(&self) -> [u8; 32] { self.digest }
    pub fn record(&self) -> &DecidedSubmit { &self.record }
    pub fn kind(&self) -> SubmissionKind { self.kind }
}

/// A WAL sequence counts effects, including stationary effects. A volatile
/// transition and an unchanged register without a WAL entry have no sequence.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Transition {
    before: TimedCut,
    after: TimedCut,
    sequence: Option<u64>,
}

impl Transition {
    pub fn before(self) -> TimedCut { self.before }
    pub fn after(self) -> TimedCut { self.after }
    pub fn sequence(self) -> Option<u64> { self.sequence }
    pub fn advanced(self) -> bool { self.before != self.after }

    fn submission(before: TimedCut, after: TimedCut, sequence: Option<u64>) -> io::Result<Self> {
        require!(writer_step::submission_advance(
            before.basis.database_id() == after.basis.database_id(),
            before.basis.position(), before.system_time.0, after.basis.position(), after.system_time.0,
        ), "submission did not advance its database and clock");
        Ok(Self { before, after, sequence })
    }

    fn control(before: TimedCut, after: TimedCut, sequence: Option<u64>, register: bool) -> io::Result<Self> {
        if before == after { return Ok(Self { before, after, sequence }); }
        require!(writer_step::register_advance(register, before.basis.position(), after.basis.position()),
            "unexpected control motion");
        Self::submission(before, after, sequence)
    }

    fn installed(before: TimedCut, after: TimedCut, sequence: u64, installed: &Installed) -> io::Result<Self> {
        match installed {
            Installed::Submission { .. } => Self::submission(before, after, Some(sequence)),
            other => Self::control(before, after, Some(sequence), matches!(other, Installed::Register)),
        }
    }
}

fn receipt_cut(current: TimedCut, head: Head) -> Option<TimedCut> {
    let id = current.basis.database_id();
    let time = head.time?;
    let pos = head.cut.through.0;
    writer_step::receipt_origin(
        head.cut.log == LogId::of(DatabaseId(id)), pos, time.0, current.basis.position(), current.system_time.0,
    ).then_some(TimedCut { basis: Cut::new(id, pos), system_time: time })
}

impl MemoryDatabase {
    /// A replayed receipt may predate the retained row history. Check its
    /// provenance against the answering log before a host signs anything.
    pub fn recorded_cut(&self, head: Head) -> Option<TimedCut> { receipt_cut(self.cut(), head) }

    pub fn unchanged_since(&self, before: TimedCut) -> io::Result<Transition> {
        Transition::control(before, self.cut(), None, false)
    }

    pub fn volatile_register<T>(&mut self, apply: impl FnOnce(&mut Self) -> Result<T, Anomaly>)
        -> io::Result<(Result<T, Anomaly>, Transition)>
    {
        self.publication.require_control().map_err(io::Error::other)?;
        let before = self.cut();
        let result = apply(self);
        Ok((result, Transition::control(before, self.cut(), None, true)?))
    }
}

pub struct Published<T> {
    pub answer: SubmitOrder,
    pub transition: Transition,
    pub projection: Option<(T, Collection)>,
}

/// Consumed exactly once, under the exclusive database and writer borrows.
/// No caller may pair a record with another proposal or supply an answer.
struct PreparedTurn {
    proposal: MemoryDatabase,
    decision: Submission,
    after: Option<WitnessedLower>,
    root: Root,
}

/// Which limit the next checkpoint has to keep. A database at its limit still ends lives, or it could never become smaller.
#[derive(Clone, Copy)]
enum Root {
    Grows,
    /// The decision only removes, or folds a time.
    Keeps,
}

impl Root {
    fn after(request: &Submit, decision: &Submission) -> Self {
        // Both arms: which one the judge chose does not matter to a limit.
        let mut operations = request.ops.iter().chain(request.alternative.iter().flat_map(|alternative| &alternative.on_false));
        let removes = operations.all(|operation| matches!(operation,
            Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::DropTable { .. } | Mutation::Erase(_)
            | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_)));
        let erased = decision.kind() == (SubmissionKind::Applied { erased: true });
        if writer_w42_step::keeps_root(removes, erased) { Self::Keeps } else { Self::Grows }
    }
}

/// A host can reconstruct its projection from these results and its own opaque metadata.
/// A changed register may or may not have taken a position. The before and after heads decide.
pub enum Installed {
    Submission { decision: Box<Submission>, answer: Box<SubmitOrder>, raised: Collection },
    Register,
    Collection(Collection),
    Stationary,
}

/// The target under construction on open. A failed projection discards the entire opening.
pub trait Recovery {
    type Error: From<io::Error>;
    /// Size bound for the complete restored host projection after replay.
    fn checkpoint_host_bytes(&self) -> Result<usize, Self::Error>;
    /// Check the end of the supplied image before a repair can extend it.
    fn replayed(&mut self, _sequence: u64) -> Result<(), Self::Error> { Ok(()) }
    fn project(&mut self, database: &MemoryDatabase, transition: Transition, installed: Installed, host: &[u8]) -> Result<(), Self::Error>;
}

impl Recovery for () {
    type Error = io::Error;
    fn checkpoint_host_bytes(&self) -> io::Result<usize> { Ok(0) }
    fn project(&mut self, _: &MemoryDatabase, _: Transition, _: Installed, host: &[u8]) -> io::Result<()> {
        require!(!writer_step::states(host), "unexpected metadata on a standalone database");
        Ok(())
    }
}

enum Decision<'a> {
    Submit { record: &'a [u8], after: &'a [u8], collection: &'a [u8] },
    Register(&'a [u8]),
    Answers(&'a [u8]),
    Firing(&'a [u8]),
    Publication(&'a [u8]),
    Collection(&'a [u8]),
    Witness,
}

impl<'a> Decision<'a> {
    fn of(kind: DecisionKind, body: &'a [u8], after: &'a [u8], collection: &'a [u8]) -> Self {
        match kind {
            DecisionKind::Submit => Self::Submit { record: body, after, collection },
            DecisionKind::Register => Self::Register(body),
            DecisionKind::Answers => Self::Answers(body),
            DecisionKind::Firing => Self::Firing(body),
            DecisionKind::Collection => Self::Collection(body),
            DecisionKind::Publication => Self::Publication(body),
            DecisionKind::Witness => Self::Witness,
        }
    }

    fn encode(self, clock: &[u8], host: &[u8]) -> io::Result<Vec<u8>> {
        let empty = &[][..];
        let (kind, body, after, collection) = match self {
            Self::Submit { record, after, collection } => (DecisionKind::Submit, record, after, collection),
            Self::Register(bytes) => (DecisionKind::Register, bytes, empty, empty),
            Self::Answers(bytes) => (DecisionKind::Answers, bytes, empty, empty),
            Self::Firing(bytes) => (DecisionKind::Firing, bytes, empty, empty),
            Self::Collection(bytes) => (DecisionKind::Collection, bytes, empty, empty),
            Self::Publication(bytes) => (DecisionKind::Publication, bytes, empty, empty),
            Self::Witness => (DecisionKind::Witness, empty, empty, empty),
        };
        let mut bytes = image(&kind);
        bincode::serialize_into(&mut bytes, &(clock, host, body, after, collection)).map_err(io::Error::other)?;
        Ok(bytes)
    }

    fn decode(bytes: &'a [u8]) -> io::Result<(Self, &'a [u8], &'a [u8])> {
        type Parts<'a> = (&'a [u8], &'a [u8], &'a [u8], &'a [u8], &'a [u8]);
        let (tag, fields) = bytes.split_first_chunk::<1>().ok_or_else(|| invalid("invalid WAL decision"))?;
        let (clock, host, body, after, collection): Parts<'a> = bincode::DefaultOptions::new()
            .with_fixint_encoding().reject_trailing_bytes().deserialize(fields).map_err(|_| invalid("invalid WAL decision"))?;
        let kind = checked_kind(read_image(tag), clock, host, body, after, collection).map_err(|error| match error {
            InvalidDecision::SubmitEffects => invalid("unexpected submit effects"),
            InvalidDecision::ControlMetadata => invalid("unexpected control metadata"),
            InvalidDecision::UnknownOrEmpty => invalid("unknown or empty WAL decision"),
        })?;
        Ok((Self::of(kind, body, after, collection), clock, host))
    }

    fn install(self, database: &mut MemoryDatabase) -> io::Result<Installed> {
        match self {
            Self::Submit { record, after, collection } => install_submission(database, record, after, collection),
            Self::Register(bytes) => {
                database.install_register(bytes).map_err(io::Error::other)?;
                Ok(Installed::Register)
            }
            Self::Answers(bytes) => {
                database.restore_journal_answers(bytes).map_err(io::Error::other)?;
                Ok(Installed::Stationary)
            }
            Self::Firing(bytes) => {
                database.install_firing(bytes).map_err(io::Error::other)?;
                Ok(Installed::Stationary)
            }
            Self::Collection(bytes) => database.install_collection(bytes).map(Installed::Collection).map_err(io::Error::other),
            Self::Publication(bytes) => {
                let (positions, observed): (Vec<Version>, Timestamp) = bincode::DefaultOptions::new()
                    .with_fixint_encoding().with_limit(bytes.len() as u64).reject_trailing_bytes()
                    .deserialize(bytes).map_err(|_| invalid("invalid local publication witness"))?;
                database.record_publication(&positions, observed).map_err(io::Error::other)?;
                Ok(Installed::Stationary)
            }
            Self::Witness => Ok(Installed::Stationary),
        }
    }
}

/// The clock of a submission comes behind its effect, and the collection behind both.
fn install_submission(database: &mut MemoryDatabase, record: &[u8], after: &[u8], collection: &[u8]) -> io::Result<Installed> {
    let record = DecidedSubmit::decode(record).map_err(io::Error::other)?;
    let answer = database.install_decided(&record).map_err(|_| invalid("divergent submitted decision"))?;
    install_stated_clock(database, after)?;
    let raised = database.install_collection(collection).map_err(io::Error::other)?;
    let decision = Submission::checked(record, &answer, database.cut(), database.local_head_digest())?;
    Ok(Installed::Submission { decision: Box::new(decision), answer: Box::new(answer), raised })
}

fn install_stated_clock(database: &mut MemoryDatabase, clock: &[u8]) -> io::Result<()> {
    if writer_step::states(clock) { database.install_clock(clock).map_err(io::Error::other)?; }
    Ok(())
}

/// A group allocation belongs to exactly one writer opening. Even two
/// no-op groups ending at the same sequence have different identities.
#[derive(Debug)]
struct Group { start: u64 }

/// One exclusive turn, opened before invoking the host. Even a stationary
/// reply must come back to this same turn of this same writer opening.
#[must_use]
pub struct ReplyTurn {
    identity: Arc<()>,
    before: u64,
}

/// The only route from a grouped turn to its reply. This carries the value,
/// not a transferable permission to acknowledge an arbitrary answer.
#[must_use]
pub struct PendingReply<T> {
    group: Arc<Group>,
    before: u64,
    required: u64,
    value: T,
}

/// Physical evidence only. A stopped writer cannot deliver even a reply
/// whose decisions all happen to be held.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecisionOutcome {
    Held(rtdb_journal::Expectation),
    Unknown(rtdb_journal::Expectation),
    Refused(u64),
    Unattempted(u64),
}

#[derive(Debug)]
pub struct GroupFailure {
    group: Option<Arc<Group>>,
    source: io::Error,
}

impl GroupFailure {
    /// Consume the withheld value and disclose only decisions made by its
    /// own turn. An observation can depend on a prefix without adding to it.
    pub fn discard<T>(&self, pending: PendingReply<T>) -> io::Result<Vec<DecisionOutcome>> {
        let group = self.group.as_ref().ok_or_else(|| invalid("no active WAL group"))?;
        require!(Arc::ptr_eq(group, &pending.group), "reply outside its failed WAL group");
        let failure = self.source.get_ref().and_then(|error| error.downcast_ref::<super::local::AppendFailure>())
            .ok_or_else(|| invalid("no keeper append evidence"))?;
        let (begin, end) = writer_w42_step::turn_offsets(group.start, pending.before, pending.required);
        let begin = usize::try_from(begin).map_err(io::Error::other)?;
        let end = usize::try_from(end).map_err(io::Error::other)?;
        failure.decisions.get(begin..end).map(<[_]>::to_vec).ok_or_else(|| invalid("missing keeper decision"))
    }

    pub fn kind(&self) -> io::ErrorKind { self.source.kind() }
}

impl std::fmt::Display for GroupFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("WAL group failed, reopen before settlement")
    }
}

impl std::error::Error for GroupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.source) }
}

impl From<GroupFailure> for io::Error {
    fn from(error: GroupFailure) -> Self { io::Error::new(error.kind(), error) }
}

pub struct GroupCompletion {
    group: Arc<Group>,
    through: u64,
}

impl GroupCompletion {
    pub fn release<T>(&self, pending: PendingReply<T>) -> io::Result<T> {
        require!(writer_step::group_covers(
            Arc::ptr_eq(&self.group, &pending.group), self.group.start, pending.required, self.through,
        ), "reply outside its completed WAL group");
        Ok(pending.value)
    }
}

/// A single passive owner of the materialized state and its durable prefix.
/// Neither the engine nor the writer may be replaced independently. Even a
/// same-key, same-head snapshot is a separate opening with no publication rights.
///
/// A clock is folded before judging a turn. Flush it with the first effect, or on its own
/// before returning even a refusal. A group can contain several such turns.
pub struct DurableSession<F, D = ()> {
    pub(super) destination: D,
    pub(super) database: MemoryDatabase,
    pub(super) rotation: Option<Arc<()>>,
    turn: Option<Arc<()>>,
    pub(super) log: Log<F>,
    group: Option<Arc<Group>>,
    pending: Option<Vec<u8>>,
    pub(super) checkpoint: u64,
    pub(super) checkpoint_host_bytes: usize,
    image_size: crate::memory::FullSnapshotSize,
    /// Last checkpoint head. A later erase still needs a replacement to
    /// remove payload even while pins prevent its key settlement.
    pub(super) replaced: Version,
    outstanding: BTreeMap<Version, [u8; 16]>,
}

fn record_erases(owed: &mut BTreeMap<Version, [u8; 16]>, at: Version, installed: &Installed) {
    if let Installed::Submission { answer, .. } = installed
        && let SubmitOrder::Settled(Evidence::Applied { erasures, .. }) = answer.as_ref()
        && let Some(id) = erasures.first()
    {
        owed.insert(at, *id);
    }
}

fn stamp(database: &MemoryDatabase) -> Stamp {
    Stamp { position: database.cut().basis.position(), digest: database.journal_ancestry() }
}

pub(super) fn stopped(error: Stop<io::Error>) -> io::Error {
    match error {
        Stop::File(error) => error,
        Stop::Stopped => io::Error::other("uncertain write, reopen database"),
        Stop::Exhausted => io::Error::other("WAL sequence exhausted"),
        Stop::Injected => io::Error::other("injected WAL sync failure"),
    }
}

impl<F: Medium<Error = io::Error>> DurableSession<F> {
    pub(super) fn created(file: F, mut database: MemoryDatabase) -> Self {
        database.publication.attach_journal(Arc::new(()));
        Self {
            database, destination: (), rotation: None, turn: None, log: Log::opened(file, 0), group: None,
            image_size: Default::default(), checkpoint_host_bytes: 0,
            pending: None, checkpoint: 0, replaced: Version(0), outstanding: BTreeMap::new(),
        }
    }
}

impl<F: Medium<Error = io::Error>, D> DurableSession<F, D> {
    /// Host projections can observe but never replace the installed root.
    pub fn database(&self) -> &MemoryDatabase { &self.database }

    pub(super) fn recover_with<T: Recovery, M>(
        checkpoint: u64, mut database: MemoryDatabase, destination: D, target: &mut T,
        repair: impl FnOnce(&mut Self, Vec<Version>) -> Result<Option<(Transition, Installed)>, T::Error>,
        replay: impl FnOnce(&mut dyn FnMut(&[u8]) -> Result<Stamp, T::Error>) -> Result<(u64, M), T::Error>,
        activate: impl FnOnce(M) -> Result<F, T::Error>,
    ) -> Result<Self, T::Error> {
        // Only erases already clean in the checkpoint can be discharged by
        // recovery's barrier. A later WAL collection still needs a checkpoint.
        let replaced = database.cut().basis.version();
        let captured = database.ready_for_publication();
        let mut sequence = checkpoint;
        let (end, replayed) = replay(&mut |entry| {
            sequence = writer_step::following(sequence).ok_or_else(|| invalid("WAL sequence exhausted"))?;
            let db = &mut database;
            let before = db.cut();
            let bytes = db.open_entry(sequence, entry).map_err(io::Error::other)?;
            let (decision, clock, host) = Decision::decode(bytes)?;
            install_stated_clock(db, clock)?;
            let installed = decision.install(db)?;
            let observed = stamp(db);
            let transition = Transition::installed(before, db.cut(), sequence, &installed)?;
            target.project(db, transition, installed, host)?;
            Ok(observed)
        })?;
        require!(end == sequence, "recovered WAL coverage mismatch");
        target.replayed(sequence)?;
        let checkpoint_host_bytes = target.checkpoint_host_bytes()?;
        let outstanding = database.checkpoint_erases();
        let retired = captured.into_iter().filter(|at| outstanding.contains_key(at)).collect();
        // The entire projection must be admissible before a new opening
        // can certify this tip or retire the checkpoint's predecessors.
        let log = Log::opened(activate(replayed)?, end);
        let mut writer = Self {
            database, destination, rotation: None, turn: None, log, group: None,
            image_size: Default::default(), checkpoint_host_bytes,
            pending: None, checkpoint, replaced, outstanding,
        };
        // A recovery repair is itself a committed decision. A host that
        // tracks WAL coverage must observe that extra stationary record too.
        if let Some((transition, installed)) = repair(&mut writer, retired)? {
            target.project(writer.database(), transition, installed, &[])?;
        }
        Ok(writer)
    }

    /// Sample only after successful replacement of the physical roots. The
    /// sealed stationary record must be synced before any receipt can leave.
    /// A torn record leaves the checkpoint eligible for a new recovery stamp.
    pub(super) fn record_barrier(
        &mut self, retired: Vec<Version>, now: impl FnOnce() -> io::Result<Timestamp>,
    ) -> io::Result<Option<(Transition, Installed)>> {
        if retired.is_empty() { return Ok(None); }
        if writer_w29_step::is_outside_barrier(self.idle(), retired.iter().any(|at| !self.outstanding.contains_key(at))) {
            self.stop();
            return Err(invalid("publication outside the captured erase ledger"));
        }
        let bytes = bincode::serialize(&(&retired, now()?)).map_err(io::Error::other)?;
        let installed = self.publish(Decision::Publication(&bytes), &[], Root::Keeps)?;
        for at in retired { self.outstanding.remove(&at); }
        Ok(Some(installed))
    }

    /// Host scheduling hint. A pin can still prevent a checkpoint from settling this decision.
    pub fn newest_outstanding_erase(&self) -> Option<Version> {
        self.outstanding.last_key_value().map(|(&at, _)| at)
    }

    /// A replacement can remove a newly erased payload or discharge
    /// the remaining obligation after key retention ended.
    pub(super) fn erase_checkpoint_due(&self) -> bool {
        writer_w29_step::owes_checkpoint(
            self.newest_outstanding_erase().map(|at| at.0), self.replaced.0, self.checkpointable_erases().next().is_some(),
        )
    }

    pub(super) fn checkpointable_erases(&self) -> impl Iterator<Item = Version> + '_ {
        self.outstanding.iter().filter_map(|(&at, id)| {
            matches!(self.database.erase_status(id), Ok(ErasureState::Purged { .. })).then_some(at)
        })
    }

    /// The memory ledger accounts for live roots. Older durable roots also have to disappear.
    pub fn erase_status(&self, id: &[u8; 16]) -> Result<ErasureState, Anomaly> {
        if self.stopped() {
            use rtdb_value::error::{Kind, UnavailableKind};
            return Err(Anomaly::from_code(Kind::Unavailable(UnavailableKind::LogUnavailable).code(),
                "Reopen the database after an uncertain turn"));
        }
        self.database.durable_erase_status(id)
    }

    pub fn sequence(&self) -> u64 { self.log.sequence() }
    pub fn since_checkpoint(&self) -> u64 { writer_step::decisions_since(self.sequence(), self.checkpoint) }
    /// The capture and this session are the only two holders. Losing the
    /// capture before finishing leaves the physical publication uncertain.
    pub fn stopped(&self) -> bool {
        writer_step::session_stopped(self.log.stopped(), self.rotation.as_ref().map(Arc::strong_count))
    }
    pub fn stop(&mut self) { self.log.stop(); }
    /// A concurrent detached checkpoint can preserve observation authority.
    /// A provisional group or unsent clock never does.
    pub(super) fn committed(&self) -> bool { self.log.between_turns(&self.pending) }
    pub fn idle(&self) -> bool { writer_w42_step::session_idle(self.copying(), self.committed()) }
    pub fn copying(&self) -> bool { self.rotation.is_some() }
    /// A stopped writer refuses admission before the caller runs a turn.
    /// No arbitrary answer can pass as a refusal after a failed barrier.
    #[must_use]
    pub fn begin_group(&mut self) -> bool {
        if self.group.is_some() { self.stop(); }
        if self.stopped() { return false; }
        self.group = Some(Arc::new(Group { start: self.sequence() }));
        self.log.begin_group();
        true
    }

    pub fn grouping(&self) -> bool { self.group.is_some() }

    /// Begin the next host operation under the group lock. An abandoned
    /// operation can no longer defer a reply after the next operation begins.
    pub fn begin_reply(&mut self) -> io::Result<ReplyTurn> {
        require!(writer_step::permits_reply(ReplyPath::Group, self.grouping(), self.stopped()), "no active WAL group");
        let turn = Arc::new(());
        self.turn = Some(Arc::clone(&turn));
        Ok(ReplyTurn { identity: turn, before: self.sequence() })
    }

    /// Require the same prefix for every admitted answer. In particular,
    /// refusal and retry variants cannot opt out by claiming no new write.
    pub fn defer<T>(&mut self, turn: ReplyTurn, value: T) -> io::Result<PendingReply<T>> {
        let group = self.group.as_ref().ok_or_else(|| invalid("no active WAL group"))?;
        require!(self.turn.as_ref().is_some_and(|active| Arc::ptr_eq(active, &turn.identity)), "reply outside its WAL turn");
        self.turn = None;
        require!(writer_step::turn_settled(self.stopped(), self.pending.is_some()), "unfinished WAL turn");
        Ok(PendingReply { group: Arc::clone(group), before: turn.before, required: self.sequence(), value })
    }

    /// Only a synchronous, ungrouped turn can answer here. A grouped turn
    /// must settle its clock, defer under the lock and await end_group.
    pub fn finish_reply<T>(&mut self, value: T) -> io::Result<T> {
        require!(writer_step::permits_reply(ReplyPath::Direct, self.grouping(), self.stopped()), "cannot answer outside a WAL barrier");
        self.flush()?;
        Ok(value)
    }

    pub fn end_group(&mut self) -> Result<GroupCompletion, GroupFailure> {
        self.turn = None;
        let group = self.group.take().ok_or_else(|| GroupFailure { group: None, source: invalid("no active WAL group") })?;
        let source = match self.log.finish_turn(&self.pending) {
            Ok(()) if !self.stopped() => return Ok(GroupCompletion { group, through: self.sequence() }),
            Ok(()) => invalid("stopped WAL group"),
            Err(FinishError::UnfinishedClock) => invalid("unfinished clock decision"),
            Err(FinishError::Log(stop)) => stopped(stop),
        };
        Err(GroupFailure { group: Some(group), source })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn sync_count(&self) -> usize { self.log.sync_count }
    #[cfg(any(test, feature = "test-support"))]
    pub fn sync_failure(&self) -> bool { self.log.fail_sync }
    #[cfg(any(test, feature = "test-support"))]
    pub fn simulate_sync(&mut self, count: usize, fail: bool) {
        self.log.sync_count = count;
        self.log.fail_sync = fail;
    }

    fn admit(&mut self, next: &MemoryDatabase, host_bytes: usize, sealed_bytes: usize, root: Root) -> io::Result<()> {
        let limit = self.log.file.record_limit();
        if !writer_w42_step::record_fits(sealed_bytes, super::STAMP_BYTES, limit) {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let limit = match root {
            Root::Grows => self.log.file.growth_limit(),
            Root::Keeps => self.log.file.object_limit(),
        };
        let available = super::checkpoint::image_limit(limit, host_bytes)?;
        self.image_size.admit(next, available)
    }

    fn publish(&mut self, decision: Decision<'_>, host: &[u8], root: Root) -> io::Result<(Transition, Installed)> {
        self.publish_projected(decision, host, self.checkpoint_host_bytes, root)
    }

    // Stage installation on a detached root, then expose the result only once the log took it.
    // The identical decoder runs on reopen. A group holds the serialization lock until end_group.
    fn publish_projected(
        &mut self, decision: Decision<'_>, host: &[u8], checkpoint_host_bytes: usize, root: Root,
    ) -> io::Result<(Transition, Installed)> {
        let mut declined = false;
        let result = (|| {
            let sequence = self.log.next().ok_or_else(|| invalid("WAL sequence exhausted"))?;
            let mut entry = decision.encode(writer_step::pending_clock(&self.pending), host)?;
            let length = entry.len();
            self.database.seal_entry(sequence, &mut entry).map_err(io::Error::other)?;
            let (effect, _, _) = Decision::decode(writer_step::before_seal(&entry, length))?;
            let mut next = self.database.fork_snapshot();
            let witness = matches!(effect, Decision::Witness);
            let installed = effect.install(&mut next)?;
            let transition = Transition::installed(self.database.cut(), next.cut(), sequence, &installed)?;
            // A standalone witness was already admitted before it became
            // visible to the turn. No other effect has entered the log yet.
            if !witness {
                self.admit(&next, checkpoint_host_bytes, entry.len(), root).inspect_err(|error| {
                    declined = error.kind() == io::ErrorKind::FileTooLarge;
                })?;
            }
            self.log.decide(stamp(&next), &entry).map_err(stopped)?;
            require!(writer_w29_step::took_sequence(self.sequence(), sequence, self.stopped()), "WAL publication sequence mismatch");
            record_erases(&mut self.outstanding, next.cut().basis.version(), &installed);
            // The WAL session keeps its membership across root replacements.
            // Detached snapshots and register candidates never receive it.
            next.publication = self.database.publication.clone();
            self.database = next;
            self.checkpoint_host_bytes = checkpoint_host_bytes;
            self.pending = None;
            Ok((transition, installed))
        })();
        match writer_w42_step::publication(declined, result.is_err()) {
            Publication::Installed => result,
            Publication::Declined => {
                // Keep the earlier witnessed clock durable even when its
                // proposed companion effect cannot fit a future checkpoint.
                self.flush()?;
                Err(io::Error::new(io::ErrorKind::FileTooLarge, Capacity))
            }
            Publication::Failed => {
                self.stop();
                result
            }
        }
    }

    pub fn witness(&mut self, lower: WitnessedLower) -> io::Result<bool> {
        require!(!self.stopped(), "stopped WAL writer");
        let Some(clock) = self.database.journal_clock(lower.as_timestamp()).map_err(io::Error::other)? else { return Ok(false) };
        self.flush()?;
        let mut next = self.database.fork_snapshot();
        next.install_clock(&clock).map_err(io::Error::other)?;
        let mut entry = Decision::Witness.encode(&clock, &[])?;
        let sequence = self.log.next().ok_or_else(|| invalid("WAL sequence exhausted"))?;
        self.database.seal_entry(sequence, &mut entry).map_err(io::Error::other)?;
        self.admit(&next, self.checkpoint_host_bytes, entry.len(), Root::Keeps)?;
        next.publication = self.database.publication.clone();
        self.database = next;
        self.pending = Some(clock);
        Ok(true)
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.settle(None).map(drop)
    }

    /// Writes what the turn owes before its answer leaves.
    fn settle(&mut self, effect: Option<Decision<'_>>) -> io::Result<Transition> {
        require!(!self.stopped(), "stopped WAL writer");
        let (decision, root) = match writer_step::owed(self.pending.is_some(), effect) {
            Owed::Nothing => return self.database.unchanged_since(self.database.cut()),
            Owed::Clock => (Decision::Witness, Root::Keeps),
            Owed::Effect(decision) => (decision, Root::Grows),
        };
        let (step, _) = self.publish(decision, &[], root)?;
        if step.advanced() {
            self.stop();
            return Err(invalid("stationary settlement took a position"));
        }
        Ok(step)
    }

    /// One publication path for native and host-integrated databases. The
    /// host supplies policy only for a new position. No replay or refusal
    /// bypasses a pending witness or the settlement of an armed pin.
    pub fn submit<T>(
        &mut self, input: LocalSubmission<'_>,
        project: impl FnOnce(&Submission) -> io::Result<Projection<T>>,
    ) -> io::Result<Result<Published<T>, VersionRefusal>> {
        require!(!self.stopped(), "cannot submit on a stopped writer");
        let (principal, prepared, after) = (input.principal, input.prepared, input.witness);
        // The WAL proposal is detached by construction. Check its live
        // predecessor before taking the private copy.
        input.authority.require(&self.database).map_err(io::Error::other)?;
        let mut proposal = self.database.fork_snapshot();
        let (answer, record) = match writer_step::judged(input.order_admitted(&mut proposal)) {
            Judged::Refused(refusal) => {
                self.flush()?;
                return Ok(Err(refusal));
            }
            Judged::Settled(answer) => {
                let effect = self.database.journal_refused_pins(&proposal, &principal, &prepared.request().retry_key)
                    .map_err(io::Error::other)?;
                let transition = self.settle(effect.as_deref().map(Decision::Register))?;
                return Ok(Ok(Published { answer, transition, projection: None }));
            }
            Judged::Decided(answer, record) => (answer, record),
        };
        let decision = Submission::checked(record, &answer, proposal.cut(), proposal.local_head_digest()).inspect_err(|_| self.stop())?;
        let root = Root::after(prepared.request(), &decision);
        let turn = PreparedTurn { proposal, decision, after, root };
        let projection = match project(&turn.decision) {
            Ok(projection) => projection,
            Err(error) => {
                self.flush()?;
                return Err(error);
            }
        };
        self.publish_turn(turn, projection).map(Ok)
    }

    fn publish_turn<T>(
        &mut self, turn: PreparedTurn, projection: Projection<T>,
    ) -> io::Result<Published<T>> {
        let PreparedTurn { mut proposal, decision: proposed, after, root } = turn;
        let clock = writer_step::following_clock(match after {
            Some(lower) => proposal.journal_clock(lower.as_timestamp()).map_err(io::Error::other)?,
            None => None,
        });
        install_stated_clock(&mut proposal, &clock)?;
        let target = proposal.retention_target(projection.retention);
        let collection = proposal.journal_collection(target).map_err(io::Error::other)?;
        drop(proposal);
        let encoded = proposed.record.encode().map_err(io::Error::other)?;
        let decision = Decision::Submit { record: &encoded, after: &clock, collection: &collection };
        let (transition, Installed::Submission { decision, answer, raised }) =
            self.publish_projected(decision, &projection.metadata, projection.checkpoint_host_bytes, root)? else { unreachable!() };
        if decision.kind != proposed.kind || decision.record != proposed.record {
            self.stop();
            return Err(invalid("published submission differs from proposal"));
        }
        Ok(Published { answer: *answer, transition, projection: Some((projection.value, raised)) })
    }

    /// The host counts its complete checkpoint metadata at the proposed cut.
    pub fn register<T>(
        &mut self, host: &[u8], checkpoint_bytes: impl FnOnce(TimedCut, [u8; 32]) -> io::Result<usize>,
        apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>,
    ) -> io::Result<(Result<T, Anomaly>, Transition)> {
        require!(!self.stopped(), "stopped WAL writer");
        let before = self.database.cut();
        self.database.publication.require_control().map_err(io::Error::other)?;
        let basis = self.database.register_basis().map_err(io::Error::other)?;
        let mut candidate = self.database.fork_snapshot();
        self.database.publication.lend_control(&mut candidate.publication);
        // The register callback gets a mutable working copy. A detached
        // replacement can have the same head, clock and ancestry but different pins.
        let turn = Arc::new(());
        candidate.publication.attach_journal(Arc::clone(&turn));
        let reply = apply(&mut candidate);
        require!(candidate.publication.belongs_to(&turn), "register callback replaced its candidate");
        let change = candidate.journal_register(basis).map_err(io::Error::other)?;
        let after = candidate.cut();
        let digest = candidate.local_head_digest();
        drop(candidate);
        let transition = match change {
            Some(record) => {
                let bound = match checkpoint_bytes(after, digest) {
                    Ok(bound) => bound,
                    Err(error) => {
                        self.flush()?;
                        return Err(error);
                    }
                };
                self.publish_projected(Decision::Register(&record), host, bound, Root::Grows)?.0
            }
            None => self.database.unchanged_since(before)?,
        };
        Ok((reply, transition))
    }

    /// One exclusive read. A shared view cannot issue a durable guard.
    /// No handles enter the live root across an await. Install the entire
    /// staged batch through the replay decoder and sync before returning.
    /// Grouped writes must finish first, even for an empty answer batch.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_with_options(
        &mut self, queries: &[rtdb_typed::query::Query], at: Option<u64>,
        scope: &rtdb_domain::scope::ScopeFilter, budget: usize, options: crate::memory::ReadOptions,
        now: Timestamp, clock: Option<rtdb_typed::read::WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, rtdb_typed::read::ReadRefusal>> {
        require!(writer_step::permits_reply(ReplyPath::Direct, self.grouping(), self.stopped()), "recorded reads require an exclusive WAL turn");
        match self.database.stage_journal_read(queries, at, scope, budget, options, now, clock).await {
            Err(refusal) => {
                self.flush()?;
                Ok(Err(refusal))
            }
            Ok((page, record)) => {
                self.settle(record.as_deref().map(Decision::Answers))?;
                Ok(Ok(page))
            }
        }
    }

    /// Only the current writer may publish deadline changes. Replaying a
    /// committed firing installs its recorded slots without planning again.
    pub fn fire_registered(
        &mut self, permit: crate::memory::family::register::FiringPermit,
    ) -> io::Result<Result<(), Anomaly>> {
        let _grant = match permit.activate(&self.database) {
            Ok(grant) => grant,
            Err(error) => return Ok(Err(error)),
        };
        self.fire()
    }

    pub fn fire(&mut self) -> io::Result<Result<(), Anomaly>> {
        require!(!self.stopped(), "stopped WAL writer");
        match self.database.journal_firing() {
            Ok(Some(record)) => self.publish(Decision::Firing(&record), &[], Root::Keeps).map(|_| Ok(())),
            Ok(None) => Ok(Ok(())),
            Err(error) => Ok(Err(error)),
        }
    }

    pub fn collect(&mut self, target: Version) -> io::Result<Result<Collection, Anomaly>> {
        require!(!self.stopped(), "stopped WAL writer");
        let record = match self.database.journal_collection(target) {
            Ok(record) => record,
            Err(error) => return Ok(Err(error)),
        };
        let (_, Installed::Collection(raised)) = self.publish(Decision::Collection(&record), &[], Root::Keeps)? else { unreachable!() };
        Ok(Ok(raised))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_decision_has_one_tag_and_five_length_delimited_fields() -> io::Result<()> {
        let cases: [(u8, Decision<'_>, [&[u8]; 4]); 6] = [
            (1, Decision::Submit { record: b"r", after: b"a", collection: b"c" }, [b"h", b"r", b"a", b"c"]),
            (2, Decision::Register(b"r"), [b"h", b"r", b"", b""]),
            (3, Decision::Answers(b"r"), [b"", b"r", b"", b""]),
            (4, Decision::Firing(b"r"), [b"", b"r", b"", b""]),
            (5, Decision::Collection(b"r"), [b"", b"r", b"", b""]),
            (6, Decision::Witness, [b"", b"", b"", b""]),
        ];
        for (tag, decision, [host, body, after, collection]) in cases {
            let bytes = decision.encode(b"clock", host)?;
            let mut expected = vec![tag];
            for field in [&b"clock"[..], host, body, after, collection] {
                expected.extend_from_slice(&(field.len() as u64).to_le_bytes());
                expected.extend_from_slice(field);
            }
            assert_eq!(bytes, expected);
            let (decoded, clock, metadata) = Decision::decode(&bytes)?;
            assert_eq!(decoded.encode(clock, metadata)?, bytes);
            for end in 0..bytes.len() {
                assert!(Decision::decode(&bytes[..end]).is_err());
            }
            expected.push(0);
            assert!(Decision::decode(&expected).is_err());
        }
        Ok(())
    }

    #[test]
    fn decision_refusals_check_effects_then_host_then_witness() -> io::Result<()> {
        let refusal = |bytes: &[u8]| Decision::decode(bytes).err().unwrap().to_string();
        let mut bytes = Decision::Submit { record: b"", after: b"", collection: b"c" }.encode(b"", b"h")?;
        bytes[0] = 255;
        assert_eq!(refusal(&bytes), "unexpected submit effects");
        let mut bytes = Decision::Register(b"").encode(b"", b"h")?;
        bytes[0] = 255;
        assert_eq!(refusal(&bytes), "unexpected control metadata");
        let mut bytes = Decision::Answers(b"body").encode(b"clock", b"")?;
        for tag in [0, 6, 7, 255] {
            bytes[0] = tag;
            assert_eq!(refusal(&bytes), "unknown or empty WAL decision");
        }
        assert_eq!(refusal(&Decision::Witness.encode(b"", b"")?), "unknown or empty WAL decision");
        Ok(())
    }

    #[test]
    fn register_metadata_and_sequence_are_authenticated_before_installation() -> io::Result<()> {
        let db = MemoryDatabase::create([1; 16], [9; 32]);
        let mut next = db.fork_snapshot();
        let basis = db.register_basis().map_err(io::Error::other)?;
        next.release_feed_pin(5, b"reader", Timestamp(1)).map_err(io::Error::other)?;
        let edit = next.journal_register(basis).map_err(io::Error::other)?.unwrap();
        let host = b"release-by-host";
        let mut bytes = Decision::Register(&edit).encode(&[], host)?;
        db.seal_entry(8, &mut bytes).map_err(io::Error::other)?;
        let body = db.open_entry(8, &bytes).map_err(io::Error::other)?;
        let (decision, clock, metadata) = Decision::decode(body)?;
        assert_eq!(metadata, host);
        assert!(clock.is_empty());
        let mut reopened = db.fork_snapshot();
        assert!(matches!(decision.install(&mut reopened)?, Installed::Register));
        assert_eq!(reopened.cut(), next.cut());
        assert!(db.open_entry(9, &bytes).is_err());
        let other = MemoryDatabase::create([2; 16], [9; 32]);
        assert!(other.open_entry(8, &bytes).is_err());
        let offset = bytes.windows(host.len()).position(|field| field == host).unwrap();
        bytes[offset] ^= 1;
        assert!(db.open_entry(8, &bytes).is_err());
        Ok(())
    }

    #[test]
    fn full_checkpoint_preflight_declines_only_the_effect_and_keeps_the_witness() -> io::Result<()> {
        struct Bounded(usize);
        impl Medium for Bounded {
            type Error = io::Error;
            fn object_limit(&self) -> usize { self.0 }
            fn append(&mut self, _: u64, records: &[Vec<u8>]) -> io::Result<()> {
                assert!(records.iter().all(|record| record.len() <= self.0));
                Ok(())
            }
        }

        let mut writer = DurableSession::created(Bounded(usize::MAX), MemoryDatabase::create([1; 16], [9; 32]));
        let before = writer.database().cut();
        let lower = WitnessedLower::from_persisted_widened(Timestamp(10));
        let size = |db: &MemoryDatabase| super::super::checkpoint::snapshot_bytes(b"RTDBKPR1", db, 0).map(|bytes| bytes.len());
        writer.log.file.0 = size(writer.database())?;
        assert!(matches!(writer.witness(lower), Err(error) if error.kind() == io::ErrorKind::FileTooLarge));
        assert_eq!(writer.database().storage_witness(), None);
        assert!(writer.idle());

        writer.log.file.0 = usize::MAX;
        assert!(writer.witness(lower)?);
        let release = |db: &mut MemoryDatabase| db.release_feed_pin(5, b"reader", Timestamp(11));
        let mut candidate = writer.database().fork_snapshot();
        release(&mut candidate).map_err(io::Error::other)?;
        let host = 1024;
        writer.log.file.0 = size(&candidate)? + host;
        let result = writer.register(b"release", |_, _| Ok(host + 1), release);
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::FileTooLarge));
        assert_eq!(writer.database().cut(), before);
        assert_eq!(writer.database().storage_witness(), Some(Timestamp(10)));
        assert_eq!(writer.sequence(), 1);
        assert!(writer.idle());

        let (reply, _) = writer.register(b"release", |_, _| Ok(host), release)?;
        reply.map_err(io::Error::other)?;
        assert_eq!(writer.sequence(), 2);
        assert_eq!(writer.database().cut(), candidate.cut());
        assert_eq!(size(writer.database())? + host, writer.log.file.0);
        Ok(())
    }

    #[test]
    fn only_a_detached_session_snapshot_can_acquire_linked_children() -> io::Result<()> {
        use crate::memory::ForkShare;

        struct Sink;
        impl Medium for Sink {
            type Error = io::Error;
            fn object_limit(&self) -> usize { usize::MAX }
            fn append(&mut self, _: u64, _: &[Vec<u8>]) -> io::Result<()> { Ok(()) }
        }
        let managed = MemoryDatabase::create([2; 16], [9; 32]);
        let mut owners = crate::memory::family::ManagedFamilies::default();
        owners.register_root(&managed, None).map_err(io::Error::other)?;
        let mut journal = DurableSession::created(Sink, managed);
        assert!(journal.register(&[], |_, _| Ok(0), |_| -> Result<(), Anomaly> { panic!("unbound writer admitted") }).is_err());
        assert_eq!(journal.sequence(), 0);
        owners.trim_member(journal.database()).map_err(io::Error::other)?;

        let mut session = DurableSession::created(Sink, MemoryDatabase::create([1; 16], [9; 32]));
        assert!(session.register(&[], |_, _| Ok(0), |candidate| {
            *candidate = candidate.fork_snapshot();
            Ok(())
        }).is_err());
        assert_eq!(session.sequence(), 0);
        let mut directory = crate::memory::family::Families::default();
        directory.register_root(session.database(), None).map_err(io::Error::other)?;
        for lower in [17, 18] {
            let view = session.database();
            assert!(view.fork([2; 16], 0, [8; 32], ForkShare::Continue).is_err());
            assert!(view.fork_with_birth([2; 16], 0, [8; 32], ForkShare::Continue).is_err());
            let snapshot = view.fork_snapshot();
            assert!(snapshot.fork([2; 16], 0, [8; 32], ForkShare::Continue).is_ok());
            session.witness(WitnessedLower::from_persisted_widened(Timestamp(lower)))?;
            session.flush()?;
            directory.trim_member(session.database()).map_err(io::Error::other)?;
            assert!(directory.trim_member(&snapshot).is_err());
        }
        assert_eq!(session.sequence(), 2);
        Ok(())
    }

    #[test]
    fn a_group_cannot_acknowledge_a_clock_that_was_never_flushed() -> io::Result<()> {
        struct NoFile;
        impl Medium for NoFile {
            type Error = io::Error;
            fn object_limit(&self) -> usize { usize::MAX }
            fn append(&mut self, _: u64, _: &[Vec<u8>]) -> io::Result<()> { panic!("no record was offered") }
        }
        for clock_inside_group in [true, false] {
            let mut writer = DurableSession::created(NoFile, MemoryDatabase::create([1; 16], [9; 32]));
            assert!(writer.idle());
            assert!(writer.begin_group());
            assert!(!writer.idle());
            writer.end_group()?;
            assert!(writer.idle());
            if clock_inside_group { assert!(writer.begin_group()); }
            assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?);
            assert!(!writer.idle());
            if !clock_inside_group { assert!(writer.begin_group()); }
            assert!(matches!(writer.end_group(), Err(error) if error.kind() == io::ErrorKind::InvalidData));
            assert!(writer.stopped());
            assert_eq!(writer.sequence(), 0);
            assert_eq!(writer.sync_count(), 0);
            assert!(writer.end_group().is_err());
        }
        Ok(())
    }
}
