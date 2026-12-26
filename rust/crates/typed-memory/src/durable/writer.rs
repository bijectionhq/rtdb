//! One passive incremental writer per independent database. Its owner serializes turns and
//! withholds replies until the group barrier. The engine is the sole interpreter of WAL effects.
use std::{collections::BTreeMap, io};
use rtdb_typed::{purge::ErasureState, submit::Evidence};
use bincode::Options as _;
use rtdb_history::history_pin::RaisedFloor;
use rtdb_value::codec::{image, read_image};
use rtdb_typed::{generation_floor::GenerationLease, reservation::Order, submit::PreparedSubmission};
use rtdb_value::{
    coord::{TimedCut, Version}, epochs::{EpochExpectation, EpochRefusal}, error::Anomaly, hash::Digest,
    labels::DecisionVisibility, lapse::WitnessedLower, timestamp::Timestamp,
};

use crate::memory::{DecidedSubmit, MemoryDatabase, MemoryRead, SubmitOrder};
use super::{Directory, Stamp, invalid, wal::{Ended, FinishError, Log, Medium, Stop}};
use super::stored::{DecisionKind, InvalidDecision, checked_kind};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_step;
use writer_step::{Judged, Owed};

type Collection = RaisedFloor<TimedCut>;

/// One single-writer request. The caller has already folded its physical
/// witness, if any. A logical fixture can also advance time after a commit.
pub struct LocalSubmission<'a> {
    pub(crate) predecessor: TimedCut,
    pub(crate) prepared: &'a PreparedSubmission<'a>,
    pub(crate) principal: Digest,
    pub(crate) visibility: &'a DecisionVisibility,
    pub(crate) stamp: Timestamp,
    pub(crate) witness: Option<WitnessedLower>,
    pub(crate) cover: Option<u64>,
    pub(crate) lease: Option<&'a GenerationLease>,
    pub(crate) epochs: Option<&'a EpochExpectation>,
}

impl<'a> LocalSubmission<'a> {
    pub fn prepared(&self) -> &'a PreparedSubmission<'a> { self.prepared }
    pub fn witness(&self) -> Option<WitnessedLower> { self.witness }

    /// Consume the one-shot handoff. No public constructor or field can
    /// replace its request, time, admission policy or predecessor.
    /// Volatile family members must decide against their shared ledger.
    pub fn order(self, db: &mut MemoryDatabase) -> Result<(SubmitOrder, Option<DecidedSubmit>), EpochRefusal> {
        if db.cut() != self.predecessor {
            return Ok((SubmitOrder::Refused(rtdb_typed::submit::Refusal::EvidenceUnavailable), None));
        }
        let at = db.submission_time(self.stamp, self.witness);
        db.submit_ordered_recording(
            self.prepared, self.principal, self.visibility, at, &Order::default(), self.cover, self.lease, self.epochs,
        )
    }
}

/// A host may project a native record and request a collection target.
/// Only RTDB can create, install or publish the corresponding decision.
pub struct Projection<T> {
    pub target: Version,
    pub metadata: Vec<u8>,
    pub value: T,
}

pub struct Published<T> {
    pub answer: SubmitOrder,
    pub projection: Option<(T, Collection)>,
}

/// Consumed exactly once, under the exclusive database and writer borrows.
/// No caller may pair a record with another proposal or supply an answer.
struct PreparedTurn {
    proposal: MemoryDatabase,
    record: DecidedSubmit,
    after: Option<WitnessedLower>,
}

/// A host can reconstruct its projection from these results and its own opaque metadata.
/// A changed register may or may not have taken a position. The before and after heads decide.
pub enum Installed {
    Submission { record: Box<DecidedSubmit>, answer: Box<SubmitOrder>, raised: Collection },
    Register,
    Collection(Collection),
    Stationary,
}

/// The target under construction on open. A failed projection discards the entire opening.
pub trait Recovery {
    type Error: From<io::Error>;
    fn engine(&mut self) -> &mut MemoryDatabase;
    /// Check the end of the supplied image before a repair can extend it.
    fn replayed(&mut self, _sequence: u64) -> Result<(), Self::Error> { Ok(()) }
    fn project(&mut self, before: Version, installed: Installed, host: &[u8]) -> Result<(), Self::Error>;
}

impl Recovery for MemoryDatabase {
    type Error = io::Error;
    fn engine(&mut self) -> &mut MemoryDatabase { self }
    fn project(&mut self, _: Version, _: Installed, host: &[u8]) -> io::Result<()> {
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
        let decision = match kind {
            DecisionKind::Submit => Self::Submit { record: body, after, collection },
            DecisionKind::Register => Self::Register(body),
            DecisionKind::Answers => Self::Answers(body),
            DecisionKind::Firing => Self::Firing(body),
            DecisionKind::Collection => Self::Collection(body),
            DecisionKind::Publication => Self::Publication(body),
            DecisionKind::Witness => Self::Witness,
        };
        Ok((decision, clock, host))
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
    Ok(Installed::Submission { record: Box::new(record), answer: Box::new(answer), raised })
}

fn install_stated_clock(database: &mut MemoryDatabase, clock: &[u8]) -> io::Result<()> {
    if writer_step::states(clock) { database.install_clock(clock).map_err(io::Error::other)?; }
    Ok(())
}

/// A clock is folded before judging a turn. Flush it with the first effect, or on its own
/// before returning even a refusal. A group can contain several such turns.
pub struct SingleWriter<F> {
    pub(super) log: Log<F>,
    pending: Option<Vec<u8>>,
    pub(super) checkpoint: u64,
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

fn stopped(error: Stop<io::Error>) -> io::Error {
    match error {
        Stop::File(error) => error,
        Stop::Stopped => io::Error::other("uncertain write, reopen database"),
        Stop::Exhausted => io::Error::other("WAL sequence exhausted"),
        Stop::Injected => io::Error::other("injected WAL sync failure"),
    }
}

impl<F: Medium<Error = io::Error>> SingleWriter<F> {
    pub(super) fn created(file: F) -> Self {
        Self { log: Log::opened(file, 0), pending: None, checkpoint: 0, replaced: Version(0), outstanding: BTreeMap::new() }
    }

    pub fn recover<T: Recovery>(
        directory: &impl Directory<File = F>, file: F, length: u64, checkpoint: u64, target: &mut T,
        now: impl FnOnce() -> Timestamp,
    ) -> Result<Self, T::Error> {
        // Only erases already clean in the checkpoint can be discharged by
        // recovery's barrier. A later WAL collection still needs a checkpoint.
        let replaced = target.engine().cut().basis.version();
        let captured = target.engine().ready_for_publication();
        let mut sequence = checkpoint;
        let log = directory.recover::<T::Error>(file, length, checkpoint, |entry| {
            sequence = writer_step::following(sequence).ok_or_else(|| invalid("WAL sequence exhausted"))?;
            let db = target.engine();
            let before = db.cut().basis.version();
            let bytes = db.open_entry(sequence, entry).map_err(io::Error::other)?;
            let (decision, clock, host) = Decision::decode(bytes)?;
            install_stated_clock(db, clock)?;
            let installed = decision.install(db)?;
            let observed = stamp(db);
            target.project(before, installed, host)?;
            Ok(observed)
        })?;
        target.replayed(sequence)?;
        let db = target.engine();
        let outstanding = db.checkpoint_erases();
        let retired = captured.into_iter().filter(|at| outstanding.contains_key(at)).collect();
        let mut writer = Self { log, pending: None, checkpoint, replaced, outstanding };
        // A recovery repair is itself a committed decision. A host that
        // tracks WAL coverage must observe that extra stationary record too.
        let before = db.cut().basis.version();
        if let Some(installed) = writer.record_barrier(db, retired, now)? {
            target.project(before, installed, &[])?;
        }
        Ok(writer)
    }

    /// Sample only after successful replacement of the physical roots. The
    /// sealed stationary record must be synced before any receipt can leave.
    /// A torn record leaves the checkpoint eligible for a new recovery stamp.
    pub(super) fn record_barrier(
        &mut self, db: &mut MemoryDatabase, retired: Vec<Version>, now: impl FnOnce() -> Timestamp,
    ) -> io::Result<Option<Installed>> {
        if retired.is_empty() { return Ok(None); }
        if !self.idle() || retired.iter().any(|at| !self.outstanding.contains_key(at)) {
            self.stop();
            return Err(invalid("publication outside the captured erase ledger"));
        }
        let bytes = bincode::serialize(&(&retired, now())).map_err(io::Error::other)?;
        let installed = self.publish(db, Decision::Publication(&bytes), &[])?;
        for at in retired { self.outstanding.remove(&at); }
        Ok(Some(installed))
    }

    /// Host scheduling hint. A pin can still prevent a checkpoint from settling this decision.
    pub fn newest_outstanding_erase(&self) -> Option<Version> {
        self.outstanding.last_key_value().map(|(&at, _)| at)
    }

    /// A replacement can remove a newly erased payload or discharge
    /// the remaining obligation after key retention ended.
    pub fn erase_checkpoint_due(&self, db: &MemoryDatabase) -> bool {
        self.newest_outstanding_erase().is_some_and(|at| at > self.replaced)
            || self.checkpointable_erases(db).next().is_some()
    }

    pub(super) fn checkpointable_erases<'a>(&'a self, db: &'a MemoryDatabase) -> impl Iterator<Item = Version> + 'a {
        self.outstanding.iter().filter_map(|(&at, id)| {
            matches!(db.erase_status(id), Ok(ErasureState::Purged { .. })).then_some(at)
        })
    }

    /// The memory ledger accounts for live roots. Older durable roots also have to disappear.
    pub fn erase_status(&self, db: &MemoryDatabase, id: &[u8; 16]) -> Result<ErasureState, Anomaly> {
        db.durable_erase_status(id)
    }

    pub fn sequence(&self) -> u64 { self.log.sequence() }
    pub fn since_checkpoint(&self) -> u64 { writer_step::decisions_since(self.sequence(), self.checkpoint) }
    pub fn stopped(&self) -> bool { self.log.stopped() }
    pub fn stop(&mut self) { self.log.stop(); }
    pub fn idle(&self) -> bool { self.log.between_turns(&self.pending) }
    pub fn copying(&self) -> bool { self.log.mirrored() }
    pub fn begin_group(&mut self) { self.log.begin_group(); }

    pub fn end_group(&mut self) -> io::Result<Ended> {
        self.log.finish_turn(&self.pending).map_err(|error| match error {
            FinishError::UnfinishedClock => invalid("unfinished clock decision"),
            FinishError::Log(stop) => stopped(stop),
        })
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

    // Stage installation on a detached root, then expose the result only once the log took it.
    // The identical decoder runs on reopen. A group holds the serialization lock until end_group.
    fn publish(&mut self, db: &mut MemoryDatabase, decision: Decision<'_>, host: &[u8]) -> io::Result<Installed> {
        let result = (|| {
            let sequence = self.log.next().ok_or_else(|| invalid("WAL sequence exhausted"))?;
            let mut entry = decision.encode(writer_step::pending_clock(&self.pending), host)?;
            let length = entry.len();
            db.seal_entry(sequence, &mut entry).map_err(io::Error::other)?;
            let (effect, _, _) = Decision::decode(writer_step::before_seal(&entry, length))?;
            let mut next = db.fork_snapshot();
            let installed = effect.install(&mut next)?;
            self.log.decide(stamp(&next), &entry).map_err(stopped)?;
            record_erases(&mut self.outstanding, next.cut().basis.version(), &installed);
            *db = next;
            self.pending = None;
            Ok(installed)
        })();
        if result.is_err() { self.stop(); }
        result
    }

    pub fn witness(&mut self, db: &mut MemoryDatabase, lower: WitnessedLower) -> io::Result<bool> {
        let Some(clock) = db.journal_clock(lower.as_timestamp()).map_err(io::Error::other)? else { return Ok(false) };
        self.flush(db)?;
        db.install_clock(&clock).map_err(io::Error::other)?;
        self.pending = Some(clock);
        Ok(true)
    }

    pub fn flush(&mut self, db: &mut MemoryDatabase) -> io::Result<()> {
        self.settle(db, None)
    }

    /// Writes what the turn owes before its answer leaves.
    fn settle(&mut self, db: &mut MemoryDatabase, effect: Option<Decision<'_>>) -> io::Result<()> {
        let decision = match writer_step::owed(self.pending.is_some(), effect) {
            Owed::Nothing => return Ok(()),
            Owed::Clock => Decision::Witness,
            Owed::Effect(decision) => decision,
        };
        self.publish(db, decision, &[]).map(drop)
    }

    /// One publication path for native and host-integrated databases. The
    /// host supplies policy only for a new position. No replay or refusal
    /// bypasses a pending witness or the settlement of an armed pin.
    pub fn submit<T>(
        &mut self, db: &mut MemoryDatabase, input: LocalSubmission<'_>,
        project: impl FnOnce(&DecidedSubmit, &SubmitOrder) -> io::Result<Projection<T>>,
    ) -> io::Result<Result<Published<T>, EpochRefusal>> {
        require!(!self.stopped(), "cannot submit on a stopped writer");
        let (principal, prepared, after) = (input.principal, input.prepared, input.witness);
        let mut proposal = db.fork_snapshot();
        let (answer, record) = match writer_step::judged(input.order(&mut proposal)) {
            Judged::Refused(epoch) => {
                self.flush(db)?;
                return Ok(Err(epoch));
            }
            Judged::Settled(answer) => {
                let effect = db.journal_refused_pins(&proposal, &principal, &prepared.request().retry_key)
                    .map_err(io::Error::other)?;
                self.settle(db, effect.as_deref().map(Decision::Register))?;
                return Ok(Ok(Published { answer, projection: None }));
            }
            Judged::Decided(answer, record) => (answer, record),
        };
        let turn = PreparedTurn { proposal, record, after };
        let projection = match project(&turn.record, &answer) {
            Ok(projection) => projection,
            Err(error) => {
                self.flush(db)?;
                return Err(error);
            }
        };
        self.publish_turn(db, turn, projection).map(Ok)
    }

    fn publish_turn<T>(
        &mut self, db: &mut MemoryDatabase, turn: PreparedTurn, projection: Projection<T>,
    ) -> io::Result<Published<T>> {
        let PreparedTurn { mut proposal, record, after } = turn;
        let clock = writer_step::following_clock(match after {
            Some(lower) => proposal.journal_clock(lower.as_timestamp()).map_err(io::Error::other)?,
            None => None,
        });
        install_stated_clock(&mut proposal, &clock)?;
        let collection = proposal.journal_collection(projection.target).map_err(io::Error::other)?;
        drop(proposal);
        let encoded = record.encode().map_err(io::Error::other)?;
        let decision = Decision::Submit { record: &encoded, after: &clock, collection: &collection };
        let Installed::Submission { answer, raised, .. } = self.publish(db, decision, &projection.metadata)? else { unreachable!() };
        Ok(Published { answer: *answer, projection: Some((projection.value, raised)) })
    }

    pub fn register<T>(
        &mut self, db: &mut MemoryDatabase, host: &[u8], apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>,
    ) -> io::Result<Result<T, Anomaly>> {
        let basis = db.register_basis().map_err(io::Error::other)?;
        let mut candidate = db.fork_snapshot();
        let reply = apply(&mut candidate);
        let change = candidate.journal_register(basis).map_err(io::Error::other)?;
        drop(candidate);
        if let Some(record) = change { self.publish(db, Decision::Register(&record), host)?; }
        Ok(reply)
    }

    pub fn answers(&mut self, db: &mut MemoryDatabase, read: &MemoryRead) -> io::Result<()> {
        if let Some(record) = db.journal_answers(read).map_err(io::Error::other)? {
            self.publish(db, Decision::Answers(&record), &[])?;
        }
        Ok(())
    }

    pub fn fire(&mut self, db: &mut MemoryDatabase) -> io::Result<Result<(), Anomaly>> {
        match db.journal_firing() {
            Ok(Some(record)) => self.publish(db, Decision::Firing(&record), &[]).map(|_| Ok(())),
            Ok(None) => Ok(Ok(())),
            Err(error) => Ok(Err(error)),
        }
    }

    pub fn collect(&mut self, db: &mut MemoryDatabase, target: Version) -> io::Result<Result<Collection, Anomaly>> {
        let record = match db.journal_collection(target) {
            Ok(record) => record,
            Err(error) => return Ok(Err(error)),
        };
        let Installed::Collection(raised) = self.publish(db, Decision::Collection(&record), &[])? else { unreachable!() };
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
    fn a_group_cannot_acknowledge_a_clock_that_was_never_flushed() -> io::Result<()> {
        struct NoFile;
        impl Medium for NoFile {
            type Error = io::Error;
            fn append(&mut self, _: &[u8]) -> io::Result<()> { panic!("no record was offered") }
            fn barrier(&mut self) -> io::Result<()> { panic!("no record was offered") }
        }
        for clock_inside_group in [true, false] {
            let mut writer = SingleWriter::created(NoFile);
            let mut db = MemoryDatabase::create([1; 16], [9; 32]);
            assert!(writer.idle());
            writer.begin_group();
            assert!(!writer.idle());
            writer.end_group()?;
            assert!(writer.idle());
            if clock_inside_group { writer.begin_group(); }
            assert!(writer.witness(&mut db, WitnessedLower::from_persisted_widened(Timestamp(17)))?);
            assert!(!writer.idle());
            if !clock_inside_group { writer.begin_group(); }
            assert!(matches!(writer.end_group(), Err(error) if error.kind() == io::ErrorKind::InvalidData));
            assert!(writer.stopped());
            assert_eq!(writer.sequence(), 0);
            assert_eq!(writer.sync_count(), 0);
            assert!(writer.end_group().is_err());
        }
        Ok(())
    }
}
