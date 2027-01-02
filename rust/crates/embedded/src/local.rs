//! An exclusive Logkeeper decision log over an in-process transaction fold.
//! Recovery consumes the very same record bytes as a follower. No rows or indexes have a local encoding.
use std::{collections::BTreeSet, fmt, io, sync::Arc, time::Duration};

use bincode::Options;
use rtdb_domain::{retry_identity::RetryIdentity, scope::{DecisionScope, ScopeFilter}};
use rtdb_fold_persisted::{
    expiry_entries::ExpiryDeadline,
    sections::{HistoryFloorRaised, HistoryPin, HistoryPinReleased},
};
use crate::decision_log::{Claim, CreateLog, Decision, DecisionLog, DeclaredLoss, Refusal as LogRefusal, ReplayLog, ReplayedLog, Settled, Tip};
use rtdb_frame_evidence::frame_header::DecisionKind;
use rtdb_history::history_pin::{self, FeedPinRequest, FloorClamp, FloorHolder, PinRejection, PinTerms, RaisedFloor};
use crate::journal::contract::AnswerGuard;
use rtdb_query::sections::read::{ReadRefusal, WorkClock};
use rtdb_storage_encoding::{coord::{LogId, TimedCut, Version}, hash::Digest, schema::{Framed, Schema}};
use rtdb_domain::row_ends::ShownEnd;
use rtdb_submit::submit::{Evidence, ExpiryEntry, Head, Mutation, Refusal, SWEEP_PAGE_SIZE, SWEEP_PRINCIPAL, Submit, maintenance_key};
use rtdb_schema::model::TableName;
use rtdb_value::{error::Anomaly, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::checkpoint::{Image, ImageBound};
use crate::limits_step;
use crate::fold_step::{self, Barrier, Constraint, Publication, Stop};
use crate::engine::{AnswerBodies, Decision as Prepared, Engine, MAX_IMAGE_LIMIT, Page, RawDecision, ReadOptions, ReadQueries, basis_ahead, inline, invalid};

pub(crate) const DEFAULT_IMAGE_LIMIT: usize = 256 << 20;

pub(crate) type SubmitError = crate::submission::SubmitError<LogRefusal, Box<Claim>, DeclaredLoss, Tip, io::Error, Anomaly>;

fn write_withheld(held: Option<&Tip>, delivery: &io::Error, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match held {
        Some(tip) => write!(formatter, "decision {} held, delivery failed: {delivery}", tip.sequence),
        None => write!(formatter, "reply withheld without a new decision: {delivery}"),
    }
}

impl fmt::Display for SubmitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reserved => formatter.write_str("the submission names a reserved table"),
            Self::TooLarge => formatter.write_str("the database has no room for the submission"),
            Self::Unknown(_) => formatter.write_str("the outcome of the submission is unknown"),
            Self::Withheld { held, delivery, .. } => write_withheld(held.as_ref(), delivery, formatter),
            Self::Rejected(_) | Self::Refused(_) | Self::DeclaredLoss(_) | Self::Storage(_) =>
                fmt::Display::fmt(std::error::Error::source(self).ok_or(fmt::Error)?, formatter),
        }
    }
}

impl std::error::Error for SubmitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) | Self::Withheld { delivery: error, .. } => Some(error),
            Self::Rejected(error) => Some(error),
            Self::Refused(reason) => Some(reason),
            Self::DeclaredLoss(loss) => Some(loss),
            Self::Reserved | Self::TooLarge | Self::Unknown(_) => None,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Swept {
    pub cut: Option<Head>,
    pub next: Option<Timestamp>,
}

#[derive(Debug)]
pub(crate) enum SweepFailure {
    Database(Anomaly),
    Refused(Refusal),
}

/// Why a sweep has no answer.
enum SweepStop {
    Failed(SweepFailure),
    /// The log or the clock of this database broke.
    Broken(io::Error),
}

impl From<Anomaly> for SweepStop {
    fn from(anomaly: Anomaly) -> Self {
        Self::Failed(SweepFailure::Database(anomaly))
    }
}

/// The entries that one sweep nominates, and the first one after them.
struct DuePage {
    deadlines: Vec<ExpiryDeadline>,
    next: Option<Timestamp>,
    /// Whether `next` was read with all the entries before it. Otherwise it is read again after the sweep.
    whole: bool,
}

pub(crate) struct WitnessedSubmission {
    pub outcome: Result<Evidence, Refusal>,
    pub held: Option<Tip>,
}

fn corrupt() -> io::Error { io::ErrorKind::InvalidData.into() }

pub(crate) fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    bincode::DefaultOptions::new().with_limit(MAX_IMAGE_LIMIT as u64).serialize(value).map_err(io::Error::other)
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    bincode::DefaultOptions::new().with_limit(bytes.len() as u64).reject_trailing_bytes().deserialize(bytes).map_err(|_| corrupt())
}

/// Byte-vector wrapper using serde `serialize_bytes`/`deserialize_byte_buf` so
/// bincode sizes and copies the payload in O(1) instead of byte-by-byte while
/// keeping an identical wire format to `Vec<u8>`.
struct RawBytes(Vec<u8>);

impl Serialize for RawBytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for RawBytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RawBytesVisitor;
        impl<'de> serde::de::Visitor<'de> for RawBytesVisitor {
            type Value = RawBytes;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a byte buffer")
            }
            fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Self::Value, E> {
                Ok(RawBytes(value.to_vec()))
            }
            fn visit_byte_buf<E: serde::de::Error>(self, value: Vec<u8>) -> Result<Self::Value, E> {
                Ok(RawBytes(value))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(byte) = seq.next_element()? {
                    out.push(byte);
                }
                Ok(RawBytes(out))
            }
        }
        deserializer.deserialize_byte_buf(RawBytesVisitor)
    }
}

#[derive(Serialize, Deserialize)]
enum Entry {
    Transaction(RawBytes),
    Register(i64, RawBytes),
    Collection(RawBytes),
    Witness(i64),
    Answers(u64, AnswerBodies),
}

impl Entry {
    fn kind(&self) -> DecisionKind {
        match self {
            Self::Transaction(_) => DecisionKind::Submit,
            Self::Register(..) => DecisionKind::Register,
            Self::Collection(_) => DecisionKind::Collection,
            Self::Witness(_) => DecisionKind::Witness,
            Self::Answers(..) => DecisionKind::Answers,
        }
    }

    fn apply(&self, db: &mut Engine) -> Result<(), Anomaly> {
        match self {
            Self::Transaction(record) => inline(db.replay(&record.0)),
            Self::Witness(time) => db.state.fold_control(|head| Ok(head.witnessed(Timestamp(*time)))),
            Self::Register(at, bytes) => db.register(Timestamp(*at), &bytes.0),
            Self::Collection(bytes) => Self::apply_collection(db, &bytes.0),
            Self::Answers(at, bodies) => Self::apply_answers(db, *at, bodies),
        }
    }

    fn apply_collection(db: &mut Engine, bytes: &[u8]) -> Result<(), Anomaly> {
        let entry = rtdb_history::Entry::try_decode(bytes)?;
        let [section] = entry.sections() else { return Err(invalid()) };
        db.state.fold_control(|head| head.fold_control(section, head.head().basis.position()))
    }

    fn apply_answers(db: &mut Engine, at: u64, bodies: &AnswerBodies) -> Result<(), Anomaly> {
        inline(db.restore_answers(at, bodies))?;
        db.append_answers(at, bodies);
        Ok(())
    }
}

pub(crate) struct Local {
    db: Engine,
    /// None means unbounded until the next exact measurement succeeds.
    image: Option<ImageBound>,
    log: Box<dyn DecisionLog>,
    ports: rtdb_effects::Effects,
    limit: usize,
    /// The due entries that alone fitted no record or no memory since the sweep last started over. It goes on behind the last one.
    passed_expiries: BTreeSet<ExpiryDeadline>,
    /// A definition can have staged indexes that this has not asked to activate.
    declared: bool,
    answering: Arc<()>,
    stopped: bool,
}

impl Local {
    pub fn create(store: impl CreateLog, id: [u8; 16], key: Digest, limit: usize, ports: &rtdb_effects::Effects) -> io::Result<Self> {
        let db = Engine::open(id, key.into(), ports, limit).map_err(io::Error::other)?;
        let tip = Tip::birth(db.cut().basis.version());
        let image = Image::capture(&db, tip).map_err(io::Error::other)?;
        let bytes = encode(&image)?;
        let log = store.create(id, key, tip, &bytes)?;
        let bound = ImageBound::measured(&db, bytes.len() as u64);
        Ok(Self::new(db, Some(bound), ports.clone(), log, limit))
    }

    #[cfg(feature = "sim")]
    pub fn create_volatile(id: [u8; 16], key: Digest, limit: usize, ports: &rtdb_effects::Effects) -> io::Result<Self> {
        const VOLATILE_APPEND_LIMIT: usize = 16 << 20;
        let db = Engine::open(id, key.into(), ports, limit).map_err(io::Error::other)?;
        let tip = Tip::birth(db.cut().basis.version());
        let mut incarnation = [0u8; 16];
        ports.entropy().fill_bytes(&mut incarnation).map_err(|error| io::Error::other(format!("{error:?}")))?;
        let bound = None;
        let log = Box::new(crate::decision_log::VolatileLog::new(incarnation, tip, VOLATILE_APPEND_LIMIT));
        Ok(Self::new(db, bound, ports.clone(), log, limit))
    }

    #[cfg(feature = "sim")]
    pub fn fork_volatile(&self, ports: &rtdb_effects::Effects) -> io::Result<Self> {
        let _guard = self.guard()?;
        let tip = self.log.tip();
        let mut incarnation = [0u8; 16];
        ports.entropy().fill_bytes(&mut incarnation).map_err(|error| io::Error::other(format!("{error:?}")))?;
        let log = Box::new(crate::decision_log::VolatileLog::new(incarnation, tip, self.log.append_limit()));
        let mut forked = Self::new(self.db.clone(), self.image.clone(), ports.clone(), log, self.limit);
        forked.passed_expiries = self.passed_expiries.clone();
        forked.declared = self.declared;
        Ok(forked)
    }

    fn new(db: Engine, image: Option<ImageBound>, ports: rtdb_effects::Effects, log: Box<dyn DecisionLog>, limit: usize) -> Self {
        Self { db, image, log, ports, limit, passed_expiries: BTreeSet::new(), declared: true, answering: Arc::default(), stopped: false }
    }

    pub fn from_log(log: impl ReplayLog, id: [u8; 16], key: Digest, limit: usize, ports: &rtdb_effects::Effects) -> io::Result<Self> {
        let mut db = Engine::open(id, key.into(), ports, limit).map_err(io::Error::other)?;
        let (root, bytes) = log.root();
        let image: Image = decode(bytes)?;
        inline(image.install(&mut db, root)).map_err(io::Error::other)?;
        let mut tip = root;
        let replayed = log.replay(&mut |decision| {
            let entry: Entry = decode(decision.body())?;
            if !fold_step::replay_follows(decision.prior() == tip, entry.kind() == decision.kind()) { return Err(corrupt()); }
            entry.apply(&mut db).map_err(io::Error::other)?;
            tip = tip.after(decision.kind(), db.cut().basis.version()).ok_or_else(corrupt)?;
            if decision.next() != tip { return Err(corrupt()); }
            Ok(())
        })?;
        if replayed.tip() != tip { return Err(corrupt()); }
        // The root predates the tail and installation can rebuild missing sections.
        // Recovery itself has no admission limit, even when reopened with a smaller budget.
        let bound = Self::initial_bound(&db, tip);
        Ok(Self::new(db, bound, ports.clone(), replayed.activate()?, limit))
    }

    /// The current engine at birth or after installation needs no admission.
    /// If capture fails, leave the cache empty so the next append must measure its successor exactly.
    fn initial_bound(db: &Engine, tip: Tip) -> Option<ImageBound> {
        match ImageBound::measure(db, tip) {
            Ok(bound) => bound,
            Err(_) => None,
        }
    }

    pub fn stopped(&self) -> bool { self.stopped }
    pub fn settle(&self, claim: &Claim) -> io::Result<Settled> { self.log.settle(claim) }
    #[cfg(all(test, feature = "sim"))]
    pub fn unsettled(&self) -> Option<Claim> { self.log.unsettled().cloned() }
    #[cfg(test)]
    pub fn witness(&self) -> io::Result<(Tip, rtdb_log::VerifiedAppend)> { self.log.witness() }
    #[cfg(test)]
    pub fn tip(&self) -> io::Result<Tip> { self.guard().map(|_| self.log.tip()) }
    #[cfg(test)]
    pub fn image_bound(&self) -> Option<u64> { self.image.as_ref().map(|bound| bound.bytes) }

    fn guard(&self) -> io::Result<AnswerGuard> {
        if self.stopped { return Err(io::ErrorKind::NotConnected.into()); }
        Ok(AnswerGuard::new((self.log.answer_guard()?, self.answering.clone())))
    }

    pub fn guard_cut(&self) -> io::Result<(TimedCut, Option<AnswerGuard>)> { Ok((self.db.cut(), Some(self.guard()?))) }
    pub fn guarded_clock(&self) -> io::Result<Option<rtdb_local_log::ClockReading>> {
        if self.stopped { return Err(io::ErrorKind::NotConnected.into()); }
        self.log.guarded_clock()
    }
    pub fn guarded_clock_and_cut(&self) -> io::Result<Option<(rtdb_local_log::ClockReading, TimedCut)>> {
        if self.stopped { return Err(io::ErrorKind::NotConnected.into()); }
        Ok(self.log.guarded_clock()?.map(|reading| (reading, self.db.cut())))
    }
    pub fn current_cut(&self) -> io::Result<TimedCut> { self.guard().map(|_| self.db.cut()) }
    pub fn snapshot(&self) -> io::Result<Engine> { self.guard().map(|_| self.db.clone()) }
    /// Due by its size, or while a root holds what an erase took: all of it before the first image after the erase, and the key
    /// of each erased row until an image whose floor has reached the erase.
    pub fn checkpoint_due(&self) -> io::Result<bool> {
        let _guard = self.guard()?;
        self.checkpoint_due_local()
    }

    /// Local compaction check used before a write or sweep that will itself commit or guard against the log.
    pub(crate) fn checkpoint_due_local(&self) -> io::Result<bool> {
        let unwritten = self.last_erase().is_some_and(|last| fold_step::advances(last, self.db.imaged.0));
        Ok(self.log.compaction_due() || unwritten || self.owed_floor()?.is_some())
    }

    fn last_erase(&self) -> Option<u64> {
        self.db.erases.values().map(|at| at.basis.version().0).fold(None, fold_step::latest_erase)
    }

    /// The floor that lets the next image leave out the keys of erased rows, as far as no pin keeps the history below it.
    pub fn owed_floor(&self) -> io::Result<Option<Version>> {
        let checkpoint = self.db.checkpoint_floor.0;
        let Some(last) = fold_step::outstanding_floor(self.last_erase(), checkpoint) else { return Ok(None) };
        let floor = self.db.plan_floor(Version(last), None).map_err(io::Error::other)?.floor.basis.version();
        Ok(fold_step::outstanding_floor(Some(floor.0), checkpoint).map(Version))
    }

    pub fn checkpoint(&mut self) -> io::Result<()> {
        if !fold_step::exclusive(Arc::strong_count(&self.answering)) { return Err(io::ErrorKind::ResourceBusy.into()); }
        let tip = self.log.tip();
        if !self.log.records_bytes()
            && matches!(
                inline(crate::checkpoint::compact_in_place(&mut self.db, tip)).map_err(io::Error::other)?,
                crate::checkpoint::CompactOutcome::InPlace { .. }
            )
        {
            self.replace_checkpoint(&[])?;
            self.image = None;
            return Ok(());
        }
        self.rebuild_checkpoint(tip)
    }

    fn replace_checkpoint(&mut self, image: &[u8]) -> io::Result<()> {
        self.log.checkpoint(image).inspect_err(|_| self.stopped = true)
    }

    fn rebuild_checkpoint(&mut self, tip: Tip) -> io::Result<()> {
        let durable = self.log.records_bytes();
        let (snapshot, streams) = if durable {
            Image::capture_with_streams(&self.db, tip).map_err(io::Error::other)?
        } else {
            (Image::capture(&self.db, tip).map_err(io::Error::other)?, Default::default())
        };
        let image = if durable { encode(&snapshot)? } else { Vec::new() };
        if durable {
            let mut next = self.db.clone();
            if let crate::checkpoint::CompactOutcome::InPlace { rebuilt } =
                inline(crate::checkpoint::compact_in_place(&mut next, tip)).map_err(io::Error::other)?
            {
                self.replace_checkpoint(&image)?;
                self.db = next;
                self.image = if !rebuilt {
                    Some(ImageBound::from_captured(&self.db, image.len() as u64, streams))
                } else {
                    Self::initial_bound(&self.db, tip)
                };
                return Ok(());
            }
        }
        let mut next = Engine::open(self.db.id().0, self.db.key.clone(), &self.ports, self.limit).map_err(io::Error::other)?;
        inline(snapshot.install(&mut next, tip)).map_err(io::Error::other)?;
        self.replace_checkpoint(&image)?;
        self.db = next;
        // Installation may have rebuilt indexes or changed the retained masks.
        // Volatile logs never enforce serialized image bounds, so skip the
        // redundant second full-database capture and size-check pass.
        self.image = if durable { Self::initial_bound(&self.db, tip) } else { None };
        Ok(())
    }

    fn append_body(&self, entry: &Entry) -> Result<Vec<u8>, SubmitError> {
        let body = encode(entry).map_err(SubmitError::Storage)?;
        if !limits_step::fits(body.len() as u64, self.log.append_limit() as u64) { return Err(SubmitError::TooLarge); }
        Ok(body)
    }

    fn publish(
        &mut self, entry: Entry, next: Engine, reducing: bool, prepared: Option<Box<rtdb_tx::transact::PreparedAppend>>,
    ) -> Result<Tip, SubmitError> {
        let durable = self.log.records_bytes();
        let body = if durable { self.append_body(&entry)? } else { Vec::new() };
        let decision = Decision::new(self.log.tip(), entry.kind(), next.cut().basis.version(), &body)
            .ok_or_else(|| SubmitError::Storage(corrupt()))?;
        let expected = decision.next();
        let image = if durable {
            Some(self.publication_image(&entry, &next, expected, body.len() as u64, reducing, prepared)?)
        } else {
            drop(prepared);
            None
        };
        self.log.append(decision).map_err(SubmitError::Refused)?;
        self.install_after_barrier(next, expected, image)
    }

    fn publication_image(
        &self, entry: &Entry, next: &Engine, expected: Tip, bytes: u64, reducing: bool,
        prepared: Option<Box<rtdb_tx::transact::PreparedAppend>>,
    ) -> Result<ImageBound, SubmitError> {
        let limit = limits_step::image_limit(reducing, self.limit, MAX_IMAGE_LIMIT) as u64;
        if !limits_step::fits(bytes, limit) { return Err(SubmitError::TooLarge); }
        let bound = self.incremental_bound(entry, next, bytes, prepared.as_deref());
        drop(prepared);
        match crate::turn_step::usable_bound(bound.map(|bound| (bound.bytes, bound)), limit) {
            Some(bound) => Ok(bound),
            None => Self::check_image(next, expected, limit),
        }
    }

    fn incremental_bound(
        &self, entry: &Entry, next: &Engine, bytes: u64, prepared: Option<&rtdb_tx::transact::PreparedAppend>,
    ) -> Option<ImageBound> {
        let bound = self.image.clone()?;
        match entry {
            Entry::Transaction(_) => bound.advance(&self.db, next, Some(prepared?.write())),
            Entry::Witness(_) => bound.advance(&self.db, next, None),
            Entry::Answers(..) => bound.answers(bytes),
            Entry::Register(..) | Entry::Collection(_) => None,
        }
    }

    fn check_image(next: &Engine, expected: Tip, limit: u64) -> Result<ImageBound, SubmitError> {
        // Nothing is appended yet, so a measure that fails decided nothing.
        let image = ImageBound::measure(next, expected).map_err(SubmitError::Rejected)?
            .ok_or(SubmitError::TooLarge)?;
        if !limits_step::fits(image.bytes, limit) { return Err(SubmitError::TooLarge); }
        Ok(image)
    }

    fn barrier(&mut self, expected: Tip) -> Barrier<LogRefusal, Box<Claim>, DeclaredLoss> {
        match self.log.barrier() {
            Settled::Held(tip) => Barrier::Held(tip == expected),
            Settled::Refused(reason) => Barrier::Refused(reason),
            Settled::Unknown(claim) => Barrier::Unknown(claim),
            Settled::DeclaredLoss(loss) => Barrier::DeclaredLoss(loss),
        }
    }

    fn install_after_barrier(&mut self, next: Engine, expected: Tip, image: Option<ImageBound>) -> Result<Tip, SubmitError> {
        match fold_step::publication(self.barrier(expected)) {
            Publication::Install => {
                self.db = next;
                self.image = image;
                Ok(expected)
            }
            Publication::Reject(reason) => {
                // A definite refusal settles this decision but the barrier consumed the writer's tenure.
                self.stopped = true;
                Err(SubmitError::Refused(reason))
            }
            Publication::Stop(cause) => {
                self.stopped = true;
                Err(Self::stopped_error(cause))
            }
        }
    }

    fn stopped_error(cause: Stop<Box<Claim>, DeclaredLoss>) -> SubmitError {
        match cause {
            Stop::Mismatch => SubmitError::Storage(corrupt()),
            Stop::Unknown(claim) => SubmitError::Unknown(claim),
            Stop::DeclaredLoss(loss) => SubmitError::DeclaredLoss(loss),
        }
    }

    fn control_inner(&mut self, entry: Entry, guard_after: bool) -> io::Result<Result<(), Anomaly>> {
        if !self.log.records_bytes() && matches!(entry, Entry::Witness(_)) {
            let decision = Decision::new(self.log.tip(), entry.kind(), self.db.cut().basis.version(), &[])
                .ok_or_else(corrupt)?;
            let expected = decision.next();
            self.log.append(decision).map_err(io::Error::other)?;
            match fold_step::publication(self.barrier(expected)) {
                Publication::Install => {
                    if let Err(error) = entry.apply(&mut self.db) {
                        self.stopped = true;
                        return Ok(Err(error));
                    }
                    self.image = None;
                }
                Publication::Reject(reason) => {
                    self.stopped = true;
                    return Err(io::Error::other(SubmitError::Refused(reason)));
                }
                Publication::Stop(cause) => {
                    self.stopped = true;
                    return Err(io::Error::other(Self::stopped_error(cause)));
                }
            }
            if guard_after {
                let _guard = self.guard()?;
            }
            return Ok(Ok(()));
        }
        let mut next = self.db.clone();
        if let Err(error) = entry.apply(&mut next) { return Ok(Err(error)); }
        self.publish(entry, next, true, None).map_err(io::Error::other)?;
        if guard_after {
            let _guard = self.guard()?;
        }
        Ok(Ok(()))
    }

    fn control(&mut self, entry: Entry) -> io::Result<Result<(), Anomaly>> {
        self.control_inner(entry, true)
    }

    fn section(&mut self, now: Option<Timestamp>, section: Result<Framed, Anomaly>) -> io::Result<Result<(), Anomaly>> {
        match section.and_then(|section| rtdb_history::Entry::new(vec![section])?.encode()) {
            Ok(bytes) => self.control(match now {
                Some(at) => Entry::Register(at.0, RawBytes(bytes)),
                None => Entry::Collection(RawBytes(bytes)),
            }),
            Err(error) => Ok(Err(error)),
        }
    }

    pub fn witness_time(&mut self, now: Timestamp) -> io::Result<()> {
        if let Some(at) = fold_step::clock_move(self.db.storage_witness().map(|held| held.0), now.0) {
            self.control(Entry::Witness(at))?.map_err(io::Error::other)?;
        }
        Ok(())
    }

    fn witness_time_before_submit(&mut self, now: Timestamp) -> io::Result<()> {
        if let Some(at) = fold_step::clock_move(self.db.storage_witness().map(|held| held.0), now.0) {
            self.control_inner(Entry::Witness(at), false)?.map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub fn submit_witnessed(
        &mut self, request: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<WitnessedSubmission, SubmitError> {
        self.witness_time_before_submit(now).map_err(SubmitError::Storage)?;
        self.submit(request, principal, scope, now)
    }

    pub fn submit(
        &mut self, request: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<WitnessedSubmission, SubmitError> {
        let decided = self.decide(request, principal, scope, now)?;
        let activated = self.activate_indexes(now);
        // When `decide` just committed a fresh append through the log barrier and no
        // follow-up index activation ran, the committed append already proved this
        // writer's generation was unfenced. Only guard when returning a cached answer
        // or after index activation.
        if decided.held.is_none() || activated {
            if let Err(delivery) = self.guard() {
                return Err(SubmitError::Withheld { held: decided.held, delivery, interrupted: None });
            }
        }
        Ok(decided)
    }

    /// Activates the indexes that a definition declared, whose sections are built already. The decision before it stands
    /// whatever becomes of this, and an index without an activation stays staged until the next definition or opening.
    fn activate_indexes(&mut self, now: Timestamp) -> bool {
        if !std::mem::take(&mut self.declared) { return false; }
        let requests = fold_step::activation_batch(inline(self.db.activations()));
        self.run_activations(requests, now)
    }

    fn run_activations(&mut self, requests: Vec<Submit>, now: Timestamp) -> bool {
        let mut ran = false;
        for request in requests {
            if self.stopped { return ran; }
            ran = true;
            let _ = self.decide(&request, SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), now);
        }
        ran
    }

    fn decide(
        &mut self, request: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<WitnessedSubmission, SubmitError> {
        if !self.log.records_bytes() {
            return self.decide_volatile(request, principal, scope, now);
        }
        let prepared = self.db.prepare_inline(request, principal, scope, now).map_err(SubmitError::Rejected)?;
        let (outcome, held) = match prepared {
            Prepared::Answer(evidence) => (evidence, None),
            Prepared::Append { next, bytes, evidence, prepared } => {
                let all_remove = request.ops.iter().all(|op| matches!(op,
                    Mutation::Delete { .. } | Mutation::Erase(_) | Mutation::SweepExpired(_) | Mutation::DropTable { .. }
                ));
                let reducing = limits_step::removal_only(request.ops.len(), all_remove);
                let redefined = next.redefined();
                let tip = self.publish(Entry::Transaction(RawBytes(bytes)), *next, reducing, Some(prepared))?;
                self.declared = fold_step::activation_due(self.declared, redefined);
                (evidence, Some(tip))
            }
        };
        Ok(WitnessedSubmission { outcome: Ok(outcome), held })
    }

    fn decide_volatile(
        &mut self, request: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<WitnessedSubmission, SubmitError> {
        let raw = self.db.route_write_inline(request, principal, scope, now).map_err(SubmitError::Rejected)?;
        match raw {
            RawDecision::Answer(evidence) => Ok(WitnessedSubmission { outcome: Ok(evidence), held: None }),
            RawDecision::Prepared(prepared) => {
                let digest = prepared.record().digest_encoded(self.db.commit_prefix(prepared.cut()))
                    .map_err(SubmitError::Rejected)?;
                let decision = Decision::new(self.log.tip(), DecisionKind::Submit, prepared.cut().basis.version(), &[])
                    .ok_or_else(|| SubmitError::Storage(corrupt()))?;
                let expected = decision.next();
                self.log.append(decision).map_err(SubmitError::Refused)?;
                let evidence = match fold_step::publication(self.barrier(expected)) {
                    Publication::Install => match self.db.install_prepared_in_place(prepared, digest) {
                        Ok(evidence) => evidence,
                        Err(error) => {
                            self.stopped = true;
                            return Err(SubmitError::Rejected(error));
                        }
                    },
                    Publication::Reject(reason) => {
                        self.stopped = true;
                        return Err(SubmitError::Refused(reason));
                    }
                    Publication::Stop(cause) => {
                        self.stopped = true;
                        return Err(Self::stopped_error(cause));
                    }
                };
                self.image = None;
                self.declared = fold_step::activation_due(self.declared, self.db.redefined());
                Ok(WitnessedSubmission { outcome: Ok(evidence), held: Some(expected) })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn read_with_options_inline(
        &mut self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions, now: Timestamp,
        clock: Option<WorkClock<'_>>,
    ) -> std::result::Result<io::Result<Result<Page, ReadRefusal>>, crate::Suspended> {
        let mut result = self.db.read_with_options_inline(queries, at, scope, budget, options, now, clock)?;
        if let Ok(page) = &mut result && !page.holds.is_empty() {
            if let Err(error) = self.retain_answers(page) {
                return Ok(Err(error));
            }
        }
        if let Err(error) = self.guard() {
            return Ok(Err(error));
        }
        Ok(Ok(result))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn read_with_options(
        &mut self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions, now: Timestamp,
        clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<Page, ReadRefusal>> {
        let mut result = self.db.read_with_options(queries, at, scope, budget, options, now, clock).await;
        if let Ok(page) = &mut result && !page.holds.is_empty() {
            self.retain_answers(page)?;
        }
        let _guard = self.guard()?;
        Ok(result)
    }

    fn novel_answers(held: Option<&AnswerBodies>, bodies: Vec<Vec<u8>>) -> AnswerBodies {
        let mut added = AnswerBodies::new();
        for body in bodies {
            let same = |old: &bytes::Bytes| old.as_ref() == body.as_slice();
            if held.is_some_and(|prior| prior.iter().any(same)) || added.iter().any(same) { continue; }
            added.push_back(body.into());
        }
        added
    }

    fn retain_answers(&mut self, page: &mut Page) -> io::Result<()> {
        let at = page.cut.basis.position();
        let added = Self::novel_answers(self.db.held.get(&at), std::mem::take(&mut page.holds));
        if !added.is_empty() {
            let mut next = self.db.clone();
            next.append_answers(at, &added);
            self.publish(Entry::Answers(at, added), next, false, None).map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub fn pin_feed(
        &mut self, request: FeedPinRequest, principal: &[u8], terms: PinTerms, now: Timestamp,
    ) -> io::Result<Result<TimedCut, Anomaly>> {
        self.witness_time(now)?;
        let name = history_pin::feed_pin_name(principal, request.client_id);
        if let Some(rejection) = match self.db.head().meta.pin_rejection(&name, request.until, terms.settling) {
            Ok(rejection) => rejection,
            Err(error) => return Ok(Err(error)),
        } {
            return self.reject_pin(rejection, now);
        }
        self.install_pin(&request, &name, terms, now)
    }

    fn install_pin(&mut self, request: &FeedPinRequest, name: &str, terms: PinTerms, now: Timestamp) -> io::Result<Result<TimedCut, Anomaly>> {
        match self.db.plan_pin(request, name, terms) {
            Ok(Some(pin)) => if let Err(error) = self.section(Some(now), Framed::encode(&pin))? { return Ok(Err(error)); },
            Ok(None) => {}
            Err(error) => return Ok(Err(error)),
        }
        let _guard = self.guard()?;
        let at = self.db.head().meta.pin(name).and_then(|pin| pin.at).ok_or_else(corrupt)?;
        Ok(inline(self.db.stamp(Version(at))))
    }

    fn reject_pin(&mut self, rejection: PinRejection, now: Timestamp) -> io::Result<Result<TimedCut, Anomaly>> {
        if let Some(expired) = rejection.record {
            let rejected = rtdb_fold_persisted::sections::HistoryPinRejected(expired);
            if let Err(error) = self.section(Some(now), Framed::encode(&rejected))? { return Ok(Err(error)); }
        }
        Ok(Err(rejection.answer))
    }

    pub fn release_feed_pin(&mut self, id: u64, principal: &[u8], now: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.witness_time(now)?;
        self.section(Some(now), Framed::encode(&HistoryPinReleased { name: history_pin::feed_pin_name(principal, id) }))
    }

    pub fn reclaim(&mut self, requested: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        let raised = match self.db.plan_floor(requested, None) {
            Ok(raised) => raised,
            Err(error) => return Ok(Err(error)),
        };
        let version = raised.floor.basis.version();
        let floor = raised.floor;
        if fold_step::advances(version.0, self.db.retained_floor().0) {
            let section = HistoryFloorRaised { position: version, time: floor.system_time.0 };
            if let Err(error) = self.section(None, Framed::encode(&section))? { return Ok(Err(error)); }
        }
        let _guard = self.guard()?;
        Ok(Ok(raised))
    }

    /// Puts the sweep behind the last entry due at `through`, as if that entry alone fitted no record.
    #[cfg(test)]
    pub fn pass_expiry(&mut self, through: Timestamp) -> Result<(), Anomaly> {
        self.passed_expiries.extend(inline(self.db.expiries(through.0, None))?.pop());
        Ok(())
    }

    /// The next expiry that a sweep at `now` tells after the last entry due at `through` alone fitted no record.
    #[cfg(test)]
    pub fn next_after_passing(&mut self, through: Timestamp, now: Timestamp) -> Result<Option<Timestamp>, Anomaly> {
        self.pass_expiry(through)?;
        self.next_after_sweep(now)
    }

    pub fn sweep_expired(&mut self, now: Timestamp, nonce: [u8; 24]) -> io::Result<Result<Swept, SweepFailure>> {
        self.witness_time(now)?;
        match self.sweep(now, nonce) {
            Ok(swept) => Ok(Ok(swept)),
            Err(SweepStop::Failed(failure)) => Ok(Err(failure)),
            Err(SweepStop::Broken(error)) => Err(error),
        }
    }

    fn sweep(&mut self, now: Timestamp, nonce: [u8; 24]) -> Result<Swept, SweepStop> {
        let page = if self.passed_expiries.is_empty() { self.due_first(now)? } else { self.due_after(now)? };
        self.sweep_page(page, now, nonce)
    }

    fn sweep_page(&mut self, page: DuePage, now: Timestamp, nonce: [u8; 24]) -> Result<Swept, SweepStop> {
        let DuePage { mut deadlines, next, whole } = page;
        if deadlines.is_empty() { return Ok(Swept { cut: None, next }); }
        let key = maintenance_key(now, Duration::MAX, nonce).map_err(|error| SweepStop::Broken(io::Error::other(error)))?;
        let nominated = deadlines.len();
        let Some(cut) = self.fit_sweep(&mut deadlines, &key, now)? else {
            self.passed_expiries.extend(deadlines.pop());
            return Ok(Swept { cut: None, next: self.next_after_sweep(now)? });
        };
        let known = fold_step::next_expiry_known(whole, deadlines.len(), nominated, !self.passed_expiries.is_empty());
        Ok(Swept { cut, next: if known { next } else { self.next_after_sweep(now)? } })
    }

    /// Submits the entries, or their first half until they fit a record. Without an answer, not even the first one did.
    fn fit_sweep(
        &mut self, deadlines: &mut Vec<ExpiryDeadline>, key: &RetryIdentity, now: Timestamp,
    ) -> Result<Option<Option<Head>>, SweepStop> {
        std::iter::successors(Some(deadlines.len()), |rows| fold_step::fewer_rows(*rows))
            .find_map(|size| {
                deadlines.truncate(size);
                self.submit_sweep(deadlines, key, now).transpose()
            }).transpose()
    }

    /// The first entry behind the last one that a sweep has passed, or of all.
    fn next_expiry(&self) -> Result<Option<Timestamp>, Anomaly> {
        let rows = inline(self.db.expiries(i64::MAX, self.passed_expiries.last()))?;
        Ok(rows.first().map(|entry| Timestamp(entry.at_micros)))
    }

    /// The next expiry after a sweep that ended entries or passed one. Where nothing due is left behind the last passed entry,
    /// the next sweep starts over.
    fn next_after_sweep(&mut self, now: Timestamp) -> Result<Option<Timestamp>, Anomaly> {
        let next = self.next_expiry()?;
        let over = !self.passed_expiries.is_empty() && fold_step::starts_over(next.map(|at| at.0), now.0);
        if over { self.start_over() } else { Ok(next) }
    }

    /// Lets the next sweep try the passed entries again, and gives the first of the other ones. No passed entry asks for a sweep
    /// of its own, because each can fail every time: two of them that named each other would keep the host sweeping for ever.
    /// A row before them that no sweep has tried does ask for one.
    fn start_over(&mut self) -> Result<Option<Timestamp>, Anomaly> {
        let passed = std::mem::take(&mut self.passed_expiries);
        let mut rows = inline(self.db.expiries(i64::MAX, None))?;
        loop {
            if let Some(entry) = rows.iter().find(|entry| !passed.contains(*entry)) { return Ok(Some(Timestamp(entry.at_micros))); }
            let Some(last) = rows.pop() else { return Ok(None) };
            rows = inline(self.db.expiries(i64::MAX, Some(&last)))?;
        }
    }

    /// The due entries behind the last passed one. Without one the next sweep starts over.
    fn due_after(&mut self, now: Timestamp) -> Result<DuePage, Anomaly> {
        let deadlines = inline(self.db.expiries(now.0, self.passed_expiries.last()))?;
        if !deadlines.is_empty() { return Ok(DuePage { deadlines, next: None, whole: false }); }
        Ok(DuePage { deadlines, next: self.start_over()?, whole: true })
    }

    fn due_first(&self, now: Timestamp) -> Result<DuePage, Anomaly> {
        let mut deadlines = inline(self.db.expiries(i64::MAX, None))?;
        let due = deadlines.partition_point(|entry| fold_step::due(entry.at_micros, now.0));
        let next = deadlines.get(due).map(|entry| Timestamp(entry.at_micros));
        deadlines.truncate(due);
        Ok(DuePage { deadlines, next, whole: fold_step::whole_due_page(due, SWEEP_PAGE_SIZE) })
    }

    /// The cut of a decided sweep, which has none where nothing was left to end, or no answer if the batch is too large
    /// for a record.
    fn submit_sweep(
        &mut self, deadlines: &[ExpiryDeadline], key: &RetryIdentity, now: Timestamp,
    ) -> Result<Option<Option<Head>>, SweepStop> {
        let entries = nominated_entries(deadlines)?;
        let request = Submit::sweep(LogId::of(self.db.id()).bytes(), key.clone(), entries);
        let outcome = match self.submit(&request, SWEEP_PRINCIPAL, &DecisionScope::unrestricted(), now) {
            Ok(result) => result.outcome,
            Err(error) if sweep_batch_oversized(&error) => return Ok(None),
            Err(SubmitError::Rejected(anomaly)) => return Err(anomaly.into()),
            Err(error) => return Err(SweepStop::Broken(io::Error::other(error))),
        };
        Self::sweep_answer(outcome)
    }

    fn sweep_answer(outcome: Result<Evidence, Refusal>) -> Result<Option<Option<Head>>, SweepStop> {
        match outcome {
            Ok(Evidence::Unrecorded(Refusal::Unsupported { .. })) => Ok(None),
            Ok(Evidence::Applied { head, .. }) => Ok(Some(Some(head))),
            Ok(Evidence::Validated { .. }) => Ok(Some(None)),
            Ok(Evidence::Unrecorded(reason) | Evidence::Refused(reason)) | Err(reason) => {
                Err(SweepStop::Failed(SweepFailure::Refused(reason)))
            }
        }
    }
}

fn nominated_entries(deadlines: &[ExpiryDeadline]) -> Result<Vec<ExpiryEntry>, Anomaly> {
    deadlines.iter().map(|deadline| {
        let table = TableName::new(&deadline.row.table.schema, &deadline.row.table.table)
            .ok_or_else(invalid)?;
        Ok(ExpiryEntry { table, key: deadline.row.row_key.clone(), expires: deadline.at_micros })
    }).collect()
}

fn sweep_batch_oversized(error: &SubmitError) -> bool {
    let code = if let SubmitError::Rejected(anomaly) = error { Some(&anomaly.code) } else { None };
    fold_step::sweeps_fewer(
        matches!(error, SubmitError::TooLarge),
        code == Some(&rtdb_budget::errors::READ_OVER_MEMORY),
        code == Some(&rtdb_log::errors::RECORD_TOO_LARGE),
    )
}

impl Engine {
    fn nominates_expiry(shown: &[ShownEnd], expires: i64) -> bool {
        let unread = shown.contains(&ShownEnd::Unread);
        let exact = shown.contains(&ShownEnd::At(expires));
        let all_ended = shown.iter().all(|end| matches!(end, ShownEnd::At(at) if fold_step::due(*at, expires)));
        fold_step::expiry_candidate(unread, exact, all_ended)
    }

    async fn expiries(&self, through: i64, after: Option<&ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>, Anomaly> {
        use rtdb_fold_persisted::expiry_entries::expiry_page_at;
        expiry_page_at(
            self.head(),
            self.buffers(),
            self.state.memory(),
            self.cut(),
            SWEEP_PAGE_SIZE,
            |mut last| {
                last.push(0);
                last
            },
            Self::nominates_expiry,
            |entry| crate::turn_step::in_window(entry.at_micros, through, after.map(|last| entry > last)),
        ).await
    }
}

impl Engine {
    pub(crate) fn register(&mut self, now: Timestamp, bytes: &[u8]) -> Result<(), Anomaly> {
        use rtdb_storage_encoding::{coord::Cut, position::TransactionKey};
        use rtdb_tx::{system_time::{TimeReq, assign, time_refusal}, transact::TransactState};
        let position = fold_step::successor(self.cut().basis.position()).ok_or_else(invalid)?;
        let time = assign(None, self.cut().predecessor_time().map(|t| t.0), TimeReq::Observed(now.0)).map_err(time_refusal)?;
        let cut = TimedCut { basis: Cut::new(self.id().0, position), system_time: Timestamp(time) };
        let entry = rtdb_history::Entry::try_decode(bytes)?;
        let [section] = entry.sections() else { return Err(invalid()) };
        let meta = self.head().meta.advance(cut)?.fold_control(section, position)?;
        let key = TransactionKey::from_version(Version(position), cut.system_time).ok_or_else(invalid)?;
        let write = rtdb_fold_persisted::live::StagedWrite::new(key, self.head().live().latest_completed_tx(), Default::default())?;
        let head = self.head().recorded(&[&write], Arc::new(meta))?.with_applied_version(Version(position));
        self.state = TransactState::new(head, self.state.memory().clone());
        self.record_digest(bytes);
        Ok(())
    }

    pub(crate) fn plan_pin(&self, request: &FeedPinRequest, name: &str, terms: PinTerms) -> Result<Option<HistoryPin>, Anomaly> {
        let meta = &self.head().meta;
        let existing = meta.live_pins(None).find(|(held, _)| held.as_str() == name).map(|(_, pin)| pin);
        meta.require_applied(rtdb_storage_encoding::coord::Cut::new(request.database.0, request.after.0))?;
        history_pin::require_feed_owner(name, existing, terms)?;
        let expires = if let Some(held) = existing {
            history_pin::feed_renewal(name, held, request.after.0, request.until, request.class, terms, meta.witnessed_lower())?
        } else { Some(request.until) };
        let time = match existing {
            Some(pin) => pin.time,
            None => inline(self.stamp(request.after))?.system_time,
        };
        Ok(expires.map(|expires| HistoryPin {
            name: name.to_owned(), time: time.0, expires: expires.0, after: Some(request.after),
            original_at: existing.and_then(|pin| pin.at).map(Version), cursor_started: None, class: request.class,
            settling: terms.settling, account: terms.account,
        }))
    }

    pub(crate) fn plan_floor(&self, requested: Version, birth: Option<u64>) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        if fold_step::advances(requested.0, self.cut().basis.position()) { return Err(basis_ahead()); }
        let held = self.head().meta.live_pins(None).filter_map(|(_, pin)| pin.after).min();
        let clamp = Self::floor_holder(fold_step::floor_clamp(requested.0, held, birth));
        let target = clamp.map_or(requested.0, |pin| pin.at);
        let version = Version(fold_step::floor_target(target, self.retained_floor().0));
        Ok(RaisedFloor { floor: inline(self.stamp(version))?, clamp })
    }

    fn floor_holder(constraint: Constraint) -> Option<FloorClamp> {
        match constraint {
            Constraint::Requested => None,
            Constraint::Hold(at) => Some(FloorClamp { holder: FloorHolder::Hold, at }),
            Constraint::Birth(at) => Some(FloorClamp { holder: FloorHolder::ForkBirth, at }),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::fold_step::*;
    use crate::limits_step::*;

    #[test]
    fn only_progress_toward_the_latest_erase_is_owed() {
        let last = [4, 9, 6].into_iter().fold(None, latest_erase);
        assert_eq!(last, Some(9));
        assert_eq!(latest_erase(None, 0), Some(0));
        assert_eq!(outstanding_floor(None, 0), None);
        assert_eq!(outstanding_floor(last, 9), None);
        assert_eq!(outstanding_floor(last, 5), last);
        assert_eq!(outstanding_floor(Some(4), 5), None);
        assert_eq!(outstanding_floor(Some(5), 5), None);
        assert_eq!(outstanding_floor(Some(6), 5), Some(6));
    }

    #[test]
    fn earliest_constraint_wins_with_holds_first_on_ties() {
        assert!(matches!(floor_clamp(9, Some(9), None), Constraint::Requested));
        assert!(matches!(floor_clamp(9, Some(5), Some(5)), Constraint::Hold(5)));
        assert!(matches!(floor_clamp(9, Some(5), Some(4)), Constraint::Birth(4)));
        assert!(matches!(floor_clamp(9, None, Some(6)), Constraint::Birth(6)));
        assert_eq!(floor_target(4, 7), 7);
        assert_eq!(floor_target(8, 7), 8);
    }

    #[test]
    fn sweep_includes_unread_rows_or_the_last_visible_expiry() {
        assert!(expiry_candidate(true, false, false));
        assert!(expiry_candidate(false, true, true));
        assert!(!expiry_candidate(false, true, false));
        assert!(!expiry_candidate(false, false, true));
        assert!(due(4, 4));
        assert!(!due(5, 4));
    }

    #[test]
    fn only_a_complete_sweep_without_passed_entries_knows_the_next_expiry() {
        assert!(whole_due_page(0, 4));
        assert!(next_expiry_known(whole_due_page(3, 4), 3, 3, false));
        assert!(!next_expiry_known(whole_due_page(4, 4), 4, 4, false));
        assert!(!next_expiry_known(true, 1, 3, false));
        assert!(!next_expiry_known(true, 3, 3, true));
    }

    #[test]
    fn only_a_matching_barrier_installs_the_fold() {
        type Outcome = Barrier<u8, u16, u32>;
        assert!(matches!(publication(Outcome::Held(true)), Publication::Install));
        assert!(matches!(publication(Outcome::Held(false)), Publication::Stop(Stop::Mismatch)));
        assert!(matches!(publication(Outcome::Refused(3)), Publication::Reject(3)));
        assert!(matches!(publication(Outcome::Unknown(7)), Publication::Stop(Stop::Unknown(7))));
        assert!(matches!(publication(Outcome::DeclaredLoss(9)), Publication::Stop(Stop::DeclaredLoss(9))));
    }

    #[test]
    fn a_successor_shares_previously_held_bodies_and_adds_each_new_answer_once() {
        use super::{Engine, Local};

        let ports = rtdb_effects::system::effects();
        let mut db = Engine::open([1; 16], [2; 32].into(), &ports, super::DEFAULT_IMAGE_LIMIT).unwrap();
        let a = vec![1; 4096];
        let b = vec![2; 4096];
        let c = vec![3; 4096];
        let (first, second, third) = (a.as_ptr(), b.as_ptr(), c.as_ptr());
        let added = Local::novel_answers(None, vec![a, vec![1; 4096]]);
        db.append_answers(1, &added);
        let held = db.held.get(&1).unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].as_ptr(), first);
        assert!(Local::novel_answers(Some(held), vec![vec![1; 4096]]).is_empty());
        let more = Local::novel_answers(Some(held), vec![b, vec![1; 4096], c, vec![2; 4096]]);
        let mut next = db.clone();
        next.append_answers(1, &more);
        assert_eq!(held.len(), 1);
        let recorded = next.held.get(&1).unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!((recorded[0].as_ptr(), recorded[1].as_ptr(), recorded[2].as_ptr()), (first, second, third));
    }

    #[test]
    fn answer_growth_covers_both_new_positions_and_widening_lengths() {
        use super::{AnswerBodies, Engine, Entry, Image, ImageBound, Tip, encode};
        use rtdb_storage_encoding::coord::Version;

        let ports = rtdb_effects::system::effects();
        let mut db = Engine::open([1; 16], [2; 32].into(), &ports, super::DEFAULT_IMAGE_LIMIT).unwrap();
        let mut tip = Tip::birth(Version(0));
        let mut bound = ImageBound::measure(&db, tip).unwrap().unwrap();
        for bodies in [vec![vec![3u8; 250]; 250], vec![vec![4; 251]], vec![vec![5; 65_536]]] {
            let bodies: AnswerBodies = bodies.into_iter().map(bytes::Bytes::from).collect();
            let entry = Entry::Answers(0, bodies.clone());
            bound = bound.answers(encode(&entry).unwrap().len() as u64).unwrap();
            db.append_answers(0, &bodies);
            tip = tip.after(entry.kind(), Version(0)).unwrap();
            assert!(encode(&Image::capture(&db, tip).unwrap()).unwrap().len() as u64 <= bound.bytes);
        }
    }

    #[test]
    fn raw_bytes_entry_wire_matches_vec_u8() {
        use super::{Entry, RawBytes, decode, encode};

        #[allow(dead_code)]
        #[derive(serde::Serialize)]
        enum LegacyEntry {
            Transaction(Vec<u8>),
            Register(i64, Vec<u8>),
            Collection(Vec<u8>),
            Witness(i64),
            Answers(u64, Vec<Vec<u8>>),
        }

        let payload = vec![1u8, 2, 3, 4, 250, 255];
        let new_bytes = encode(&Entry::Transaction(RawBytes(payload.clone()))).unwrap();
        let old_bytes = encode(&LegacyEntry::Transaction(payload.clone())).unwrap();
        assert_eq!(new_bytes, old_bytes);
        match decode::<Entry>(&old_bytes).unwrap() {
            Entry::Transaction(RawBytes(decoded)) => assert_eq!(decoded, payload),
            _ => panic!("expected Transaction"),
        }
        let bodies = [bytes::Bytes::from(payload.clone()), bytes::Bytes::new()].into_iter().collect();
        let new_answers = encode(&Entry::Answers(7, bodies)).unwrap();
        let old_answers = encode(&LegacyEntry::Answers(7, vec![payload.clone(), vec![]])).unwrap();
        assert_eq!(new_answers, old_answers);
        let Entry::Answers(7, held) = decode::<Entry>(&new_answers).unwrap() else { panic!() };
        assert_eq!(held.len(), 2);
        assert_eq!(&held[0][..], payload.as_slice());
        assert!(held[1].is_empty());
    }

    #[test]
    fn only_nonempty_removals_get_the_larger_image_limit() {
        assert_eq!(image_limit(removal_only(0, true), 8, 16), 8);
        assert_eq!(image_limit(removal_only(2, false), 8, 16), 8);
        assert_eq!(image_limit(removal_only(1, true), 8, 16), 16);
        assert!(fits(8, 8));
        assert!(!fits(9, 8));
    }

    #[test]
    fn replay_needs_both_a_matching_tip_and_kind() {
        assert!(replay_follows(true, true));
        assert!(!replay_follows(false, true));
        assert!(!replay_follows(true, false));
        assert!(exclusive(1));
        assert!(!exclusive(2));
        assert!(newer(None, i64::MIN));
        assert!(!newer(Some(4), 4));
        assert!(newer(Some(4), 5));
    }

    #[test]
    fn sweep_batch_halving_and_oversized_classification() {
        use super::sweep_batch_oversized;
        use crate::SubmitError;
        use rtdb_value::error::Anomaly;

        assert_eq!(fewer_rows(0), None);
        assert_eq!(fewer_rows(1), None);
        assert_eq!(fewer_rows(2), Some(1));
        assert_eq!(fewer_rows(64), Some(32));
        assert!(sweep_batch_oversized(&SubmitError::TooLarge));
        assert!(sweep_batch_oversized(&SubmitError::Rejected(Anomaly::from_code(
            rtdb_budget::errors::READ_OVER_MEMORY, "over memory"
        ))));
        assert!(sweep_batch_oversized(&SubmitError::Rejected(Anomaly::from_code(
            rtdb_log::errors::RECORD_TOO_LARGE, "too large"
        ))));
        assert!(!sweep_batch_oversized(&SubmitError::Rejected(Anomaly::from_code(
            rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(), "invalid"
        ))));
        assert!(!sweep_batch_oversized(&SubmitError::Reserved));
    }
}
