//! A checkpoint owns the sequence it covers. A host may attach installation metadata
//! and copy the retained history without blocking subsequent decisions.
use rtdb_journal::{CommitError, Expectation, Held, Journal, JournalDirectory, Kind, Position, Settlement, Write};
use std::{io, num::NonZeroU64, sync::Arc};
use crate::memory::{MemoryDatabase, RetentionPolicy, family::{WriterImage, WriterMode}};
use rtdb_storage_encoding::coord::TimedCut;
use rtdb_value::{codec::CanonicalCodec, timestamp::Timestamp};
use super::{
    Checkpoint, DurableSession, Recovery, checkpoint_step, invalid, stored::CheckpointSequence,
    wal, local::{self, KeeperMedium},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_w42_step;

/// Full history uses an external key. An installation supplies its own private directory and retains the key in it.
pub(super) enum Opening {
    Independent { id: [u8; 16], key: [u8; 32] },
    Installation,
}

pub(super) struct Restored<'a> {
    pub(super) database: MemoryDatabase,
    pub(super) sequence: u64,
    pub metadata: &'a [u8],
    pub host_key: [u8; 32],
}

impl<'a> Restored<'a> {
    pub fn read(format: &[u8; 8], bytes: &'a [u8], opening: Opening) -> io::Result<Self> {
        let checkpoint = Checkpoint::read(format, bytes)?;
        let (stamp, metadata) = CheckpointSequence::restore(checkpoint.metadata)
            .map_err(|_| invalid("missing checkpoint sequence"))?;
        let (key, registered) = match opening {
            Opening::Independent { id, key } => {
                require!(
                    wal::local_checkpoint(checkpoint.database, id, checkpoint.host_key, metadata.len()),
                    "wrong local database"
                );
                (key, false)
            }
            Opening::Installation => (checkpoint.host_key, true),
        };
        let mut database = MemoryDatabase::from_full_snapshot_bytes(key, checkpoint.image).map_err(io::Error::other)?;
        require!(wal::same_database(database.cut().basis.database_id(), checkpoint.database), "wrong database image");
        // The single-root installation has no lifecycle receipt journal.
        if registered {
            require!(database.publication.writer_image() == Some(WriterImage::first_epoch()),
                "installation checkpoint requires the initial serving writer");
        } else {
            require!(database.publication.writer_mode() != Some(WriterMode::Registered),
                "independent checkpoint cannot open a registered writer");
        }
        database.publication.attach_journal(Arc::new(()));
        Ok(Self { database, sequence: checkpoint_step::unstamped(stamp.sequence), metadata, host_key: checkpoint.host_key })
    }
}

fn encode(
    format: &[u8; 8], database: [u8; 16], host_key: [u8; 32], sequence: u64, host: &[u8], image: &[u8],
) -> io::Result<Vec<u8>> {
    let mut metadata = rtdb_value::codec::image(&CheckpointSequence { sequence: checkpoint_step::stamped(sequence) });
    metadata.extend_from_slice(host);
    let mut bytes = Vec::new();
    Checkpoint { database, host_key, metadata: &metadata, image }.write(format, &mut bytes)?;
    Ok(bytes)
}

/// The header, sequence and CRC all have fixed width. Use the same
/// encoder as rotation so a format change cannot omit envelope bytes.
pub(super) fn image_limit(object_limit: usize, host_bytes: usize) -> io::Result<usize> {
    let envelope = encode(&[0; 8], [0; 16], [0; 32], 0, &[], &[])?;
    checkpoint_w42_step::image_room(object_limit, envelope.len(), host_bytes)
        .ok_or_else(|| io::ErrorKind::FileTooLarge.into())
}

/// Read the suffix end only after the keeper shows the exact root we offered.
fn holds_checkpoint(journal: &dyn Journal, through: u64, image: &[u8], end: u64) -> bool {
    let observed = (journal.root() == (through, image)).then(|| journal.end());
    checkpoint_w42_step::publication_matches(observed, end)
}

pub(super) fn snapshot_bytes(format: &[u8; 8], database: &MemoryDatabase, sequence: u64) -> io::Result<Vec<u8>> {
    let image = database.export_full_snapshot_bytes().map_err(io::Error::other)?;
    encode(format, database.cut().basis.database_id(), checkpoint_step::standalone_key(), sequence, &[], &image)
}

/// RTDB chooses the storage envelope. A host versions only its opaque bytes.
const REGISTERED: &[u8; 8] = b"RTDBREG1";

/// A single registered database with an opaque host projection.
pub struct Installation {
    journal: Box<dyn Journal>,
    id: [u8; 16],
}

pub struct Destination {
    key: [u8; 32],
    answers: Arc<()>,
}

/// A queued answer cannot hold a keeper lock while its receiver is idle.
/// The receiving turn checks this identity under a fresh answer guard.
#[derive(Clone)]
pub struct AnswerEpoch(Arc<()>);

pub type InstalledSession = DurableSession<KeeperMedium, Destination>;

impl Installation {
    pub fn create(
        dir: impl JournalDirectory, id: [u8; 16], wrapping: [u8; 32], host_key: [u8; 32], host: &[u8],
    ) -> io::Result<Self> {
        let mut root = MemoryDatabase::create(id, host_key);
        root.publication = crate::memory::family::Publication::from_image(Some(WriterImage::first_epoch()));
        let image = root.export_full_snapshot_bytes().map_err(io::Error::other)?;
        let bytes = encode(REGISTERED, id, host_key, 0, host, &image)?;
        let journal = dir.create(Kind::Installation, id, wrapping, &bytes)?;
        require!(holds_checkpoint(journal.as_ref(), 0, &bytes, 0), "wrong initial checkpoint");
        Ok(Self { journal, id })
    }

    pub fn open(dir: impl JournalDirectory, id: [u8; 16], wrapping: [u8; 32]) -> io::Result<Self> {
        let journal = dir.open(Kind::Installation, id, wrapping)?;
        Ok(Self { journal, id })
    }

    pub fn recover<T: Recovery>(
        self, load: impl FnOnce(&MemoryDatabase, [u8; 32], &[u8]) -> Result<T, T::Error>,
        now: impl FnOnce() -> Timestamp,
    ) -> Result<(InstalledSession, T), T::Error>
    where T::Error: From<RotationError> {
        self.restore(load, now, |_| Ok(()))
    }

    /// Report the exact physical operation after replay and host admission,
    /// before repair can add a removal receipt at the next ordinal. The
    /// report survives failed repair and grants no logical reply rights.
    pub fn recover_and_settle<T: Recovery>(
        self, load: impl FnOnce(&MemoryDatabase, [u8; 32], &[u8]) -> Result<T, T::Error>,
        now: impl FnOnce() -> Timestamp, expected: Expectation, report: impl FnOnce(Settlement),
    ) -> Result<(InstalledSession, T), T::Error>
    where T::Error: From<RotationError> {
        self.restore(load, now, |journal| {
            // Hold the generation through the callback, then release it
            // before a repair needs exclusive access.
            let _delivery = journal.answer_guard()?;
            journal.settle(expected).map(report)
        })
    }

    fn restore<T: Recovery>(
        self, load: impl FnOnce(&MemoryDatabase, [u8; 32], &[u8]) -> Result<T, T::Error>,
        now: impl FnOnce() -> Timestamp, before_repair: impl FnOnce(&dyn Journal) -> io::Result<()>,
    ) -> Result<(InstalledSession, T), T::Error>
    where T::Error: From<RotationError> {
        let Self { journal, id } = self;
        let Restored { sequence, database, host_key, metadata } =
            Restored::read(REGISTERED, journal.root().1, Opening::Installation)?;
        require!(database.cut().basis.database_id() == id, "installation identity mismatch");
        let mut target = load(&database, host_key, metadata)?;
        let destination = Destination { key: host_key, answers: Arc::new(()) };
        let writer = local::restore(journal, sequence, database, destination, &mut target, now, before_repair)?;
        let _delivery = writer.answer_guard()?;
        Ok((writer, target))
    }
}

/// Only a keeper attempt can settle the physical removal receipt. A local
/// serialization or installation error establishes no such outcome.
#[derive(Debug)]
pub enum ReceiptFailure {
    Local(io::Error),
    Publication(CommitError),
}

impl From<io::Error> for ReceiptFailure {
    fn from(error: io::Error) -> Self {
        match error.downcast::<local::AppendFailure>() {
            Ok(failure) => Self::Publication(failure.source),
            Err(error) => Self::Local(error),
        }
    }
}

/// A replacement and the stationary removal receipt are distinct operations.
/// A failed receipt or delivery never rolls back a held replacement.
#[derive(Debug)]
pub enum RotationError {
    Local(io::Error),
    /// Preflight failed. No replacement was offered and the writer remains live.
    Capacity,
    Checkpoint { through: u64, error: CommitError },
    Receipt { checkpoint: Expectation, error: ReceiptFailure },
    /// Recovery found an installed checkpoint and attempted its missing receipt.
    Repair { through: u64, error: ReceiptFailure },
    Delivery { checkpoint: Expectation, error: io::Error },
}

impl RotationError {
    /// Ask the next opening about this exact failed operation. A checkpoint
    /// and a removal receipt use different physical positions.
    pub fn uncertain(&self) -> Option<Expectation> {
        let failure = match self {
            Self::Checkpoint { error, .. } => error,
            Self::Receipt { error, .. } | Self::Repair { error, .. } => match error {
                ReceiptFailure::Publication(error) => error,
                ReceiptFailure::Local(_) => return None,
            },
            Self::Capacity | Self::Delivery { .. } | Self::Local(_) => return None,
        };
        match failure {
            CommitError::Unknown(expected, _) => Some(*expected),
            CommitError::Refused(_) => None,
        }
    }
}

impl std::fmt::Display for RotationError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local(error) => std::fmt::Display::fmt(error, out),
            Self::Capacity => out.write_str("checkpoint exceeds the keeper object limit"),
            Self::Checkpoint { through, .. } => write!(out, "checkpoint through {through} failed"),
            Self::Receipt { checkpoint, .. } => write!(out, "{:?} held, removal receipt failed", checkpoint.position),
            Self::Repair { through, .. } => write!(out, "receipt repair for checkpoint through {through} failed"),
            Self::Delivery { checkpoint, .. } => write!(out, "{:?} held, delivery failed", checkpoint.position),
        }
    }
}

impl std::error::Error for RotationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Local(error) | Self::Delivery { error, .. } => Some(error),
            Self::Capacity => None,
            Self::Checkpoint { error, .. } => Some(error),
            Self::Receipt { error, .. } | Self::Repair { error, .. } => match error {
                ReceiptFailure::Local(error) => Some(error),
                ReceiptFailure::Publication(error) => Some(error),
            },
        }
    }
}

impl From<RotationError> for io::Error {
    fn from(error: RotationError) -> Self { Self::other(error) }
}

/// A detached copy has no publication authority. Only the original session
/// can submit the encoded image, after checking the capture's identity.
pub struct Rotation {
    identity: Arc<()>,
    cut: TimedCut,
    sequence: u64,
    key: [u8; 32],
    snapshot: MemoryDatabase,
    host_limit: usize,
    encoded: Option<Vec<u8>>,
    eligible: Vec<rtdb_storage_encoding::coord::Version>,
}

impl Rotation {
    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn encode(&mut self, host: &[u8]) -> io::Result<()> {
        require!(Arc::strong_count(&self.identity) == 2, "checkpoint session closed");
        require!(self.encoded.is_none(), "checkpoint already encoded");
        require!(host.len() <= self.host_limit, "checkpoint projection exceeded the admitted host bound");
        let image = self.snapshot.export_full_snapshot_bytes().map_err(io::Error::other)?;
        self.encoded = Some(encode(REGISTERED, self.cut.basis.database_id(), self.key, self.sequence, host, &image)?);
        Ok(())
    }
}

impl<D> DurableSession<KeeperMedium, D> {
    pub fn settle_commit(&self, expected: rtdb_journal::Expectation) -> io::Result<rtdb_journal::Settlement> {
        self.log.file.0.settle(expected)
    }

    fn publish_prefix(&mut self, through: u64, image: &[u8]) -> Result<Expectation, RotationError> {
        let end = self.log.file.0.end();
        if !checkpoint_step::covers_prefix(self.checkpoint, through, self.sequence(), end) {
            self.stop();
            return Err(RotationError::Local(invalid("keeper checkpoint coverage mismatch")));
        }
        // An oversized image was never offered. The original root and
        // suffix are intact, so collection can reduce the next capture.
        if !checkpoint_w42_step::fits_object(image.len(), self.log.file.0.object_limit()) {
            return Err(RotationError::Capacity);
        }
        let receipt = self.commit_prefix(through, image)?;
        if !holds_checkpoint(self.log.file.0.as_ref(), through, image, end) {
            self.stop();
            return Err(RotationError::Checkpoint {
                through, error: CommitError::Unknown(receipt, invalid("wrong checkpoint publication")),
            });
        }
        self.checkpoint = through;
        Ok(receipt)
    }

    fn commit_prefix(&mut self, through: u64, image: &[u8]) -> Result<Expectation, RotationError> {
        let position = Position::Checkpoint(through);
        match self.log.file.0.commit(Write { position, bytes: image }) {
            Ok(Held(expected)) | Err(CommitError::Unknown(expected, _)) if expected.position != position => {
                self.stop();
                Err(RotationError::Local(invalid("wrong checkpoint expectation")))
            }
            Ok(Held(expected)) => Ok(expected),
            Err(error) => {
                self.stop();
                Err(RotationError::Checkpoint { through, error })
            }
        }
    }
}

impl DurableSession<local::LogMedium> {
    /// Only date removal once the log has signed the removal of the entire covered prefix.
    pub(super) fn checkpoint(
        &mut self, format: &[u8; 8], now: impl FnOnce() -> io::Result<Timestamp>,
    ) -> io::Result<()> {
        require!(self.idle(), "checkpoint requires an idle writer");
        let sequence = self.sequence();
        require!(self.log.file.holds(sequence), "log checkpoint coverage mismatch");
        if self.log.file.answering() {
            return Err(io::Error::new(io::ErrorKind::ResourceBusy, "an answer is still being delivered"));
        }
        let settled: Vec<_> = self.checkpointable_erases().collect();
        let image = snapshot_bytes(format, &self.database, sequence)?;
        if let Err(error) = self.log.file.log.checkpoint(&image) {
            self.stop();
            return Err(error);
        }
        self.replaced = self.database.cut().basis.version();
        self.checkpoint = sequence;
        self.record_barrier(settled, now).map(drop)
    }
}

impl DurableSession<KeeperMedium, Destination> {
    /// Keep the session borrowed or serialized until copy-out completes.
    /// A publication takes the same keeper lock exclusively.
    pub fn answer_guard(&self) -> io::Result<rtdb_journal::AnswerGuard> {
        require!(!self.stopped(), "cannot answer from a stopped installation");
        self.log.file.0.answer_guard()
    }

    /// Observe the installed database under the same generation used for
    /// serving. A detached memory snapshot cannot supply this authority.
    pub fn observe_source<R>(&self, read: impl FnOnce(&dyn super::transitions::Source) -> R) -> io::Result<R> {
        require!(self.committed(), "cannot observe a provisional installation");
        let _guard = self.answer_guard()?;
        Ok(super::transitions::with_installation(self.database(), self.log.file.0.incarnation(), read))
    }

    pub fn answer_epoch(&self) -> AnswerEpoch {
        AnswerEpoch(self.destination.answers.clone())
    }

    pub fn accepts_answer(&self, epoch: &AnswerEpoch) -> bool {
        checkpoint_w42_step::accepts_epoch(self.stopped(), Arc::ptr_eq(&self.destination.answers, &epoch.0))
    }

    /// Rotation can shorten the WAL or discharge a physical obligation.
    /// A retained key alone cannot be released by another identical copy.
    pub fn checkpoint_due(&self, wal_limit: NonZeroU64) -> io::Result<bool> {
        require!(!self.stopped(), "cannot inspect a stopped writer");
        Ok(checkpoint_w29_step::rotation_due(self.since_checkpoint(), wal_limit.get(), self.erase_checkpoint_due()))
    }

    /// Probe the offered clock on a detached root. A blocked maintenance
    /// poll issues no observation and must not grow the WAL with clock-only
    /// entries. A released cursor can free keys at an unchanged floor.
    pub fn advance_retention(
        &mut self, policy: RetentionPolicy, lower: Option<rtdb_domain::lapse::WitnessedLower>,
    ) -> io::Result<()> {
        require!(!self.stopped(), "cannot collect on a stopped writer");
        let mut candidate = self.database.fork_snapshot();
        if let Some(lower) = lower { candidate.witness_time(lower.as_timestamp()); }
        let target = candidate.retention_target(policy);
        let raised = candidate.reclaim(target).map_err(io::Error::other)?;
        let frees_keys = candidate.ready_for_publication() != self.database.ready_for_publication();
        if checkpoint_w29_step::retention_moves(raised.floor.basis.version().0, self.database.retained_floor().0, frees_keys) {
            drop(candidate);
            if let Some(lower) = lower { self.witness(lower)?; }
            self.collect(target)?.map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// Physical compaction freezes the exact retained observation interval,
    /// including unpinned cuts. No time, window or collection decision is made.
    pub fn prepare_rotation(&mut self) -> io::Result<Rotation> {
        require!(self.idle(), "rotation requires an idle writer");
        let cut = self.database.cut();
        let snapshot = self.database.fork_snapshot();
        require!(checkpoint_step::capture_ready(
            self.database.retained_floor().0, cut.basis.position(),
            snapshot.retained_floor().0, snapshot.cut().basis.position(),
        ), "checkpoint changed the retained interval");
        let identity = Arc::new(());
        self.rotation = Some(Arc::clone(&identity));
        Ok(Rotation {
            key: self.destination.key, identity, cut, sequence: self.sequence(), snapshot, encoded: None,
            host_limit: self.checkpoint_host_bytes,
            eligible: self.checkpointable_erases().collect(),
        })
    }

    /// Always called, including after a failure while copying the host projection.
    /// Returns the held replacement, or None when encoding was abandoned.
    pub fn finish_rotation(
        &mut self, rotation: Rotation, now: impl FnOnce() -> Timestamp,
    ) -> Result<Option<Expectation>, RotationError> {
        if self.stopped() || self.grouping() || !self.rotation.take().is_some_and(|id| Arc::ptr_eq(&id, &rotation.identity)) {
            self.stop();
            return Err(RotationError::Local(invalid("checkpoint belongs to another rotation")));
        }
        let Some(image) = rotation.encoded else { return Ok(None) };
        let checkpoint = self.publish_prefix(rotation.sequence, &image)?;
        self.replaced = rotation.cut.basis.version();
        if !rotation.eligible.is_empty() {
            self.destination.answers = Arc::new(());
        }
        // Decisions accepted during encoding remain in the keeper suffix.
        self.record_barrier(rotation.eligible, || Ok(now())).map_err(|error| {
            self.stop();
            RotationError::Receipt { checkpoint, error: error.into() }
        })?;
        let _delivery = self.answer_guard().map_err(|error| {
            self.stop();
            RotationError::Delivery { checkpoint, error }
        })?;
        Ok(Some(checkpoint))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::changes::ChangeCursor;
    use rtdb_typed_engine::suspension::{Standing, Writer};
    use crate::memory::family::{ManagedFamilies, transition::MemberWriter, register::WriterRegister};
    use rtdb_storage_encoding::coord::Version;

    #[derive(Copy, Clone, Eq, PartialEq)]
    struct Initial([u8; 16]);

    impl Writer for Initial {
        fn epoch(self) -> u64 { 1 }
        fn at_epoch(self, _: u64) -> Option<Self> { None }
    }

    impl MemberWriter for Initial {
        fn database(self) -> [u8; 16] { self.0 }
    }

    #[test]
    fn a_replacement_names_its_own_prefix_even_when_the_suffix_advances() -> io::Result<()> {
        use rtdb_domain::lapse::WitnessedLower;
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let dir = || rtdb_local_log::Directory::new(&path);
        let installation = Installation::create(dir(), [1; 16], [2; 32], [3; 32], &[])?;
        let (mut writer, ()) = installation.recover::<()>(|_, _, _| Ok(()), || Timestamp(1))?;
        writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?;
        writer.flush()?;
        let mut rotation = writer.prepare_rotation()?;
        writer.witness(WitnessedLower::from_persisted_widened(Timestamp(18)))?;
        writer.flush()?;
        rotation.encode(&[])?;
        let expected = writer.finish_rotation(rotation, || Timestamp(19))?.unwrap();
        assert_eq!(expected.position, Position::Checkpoint(1));
        drop(writer);

        let mut report = None;
        let (writer, ()) = Installation::open(dir(), [1; 16], [2; 32])?
            .recover_and_settle::<()>(|_, _, _| Ok(()), || Timestamp(20), expected, |outcome| report = Some(outcome))?;
        assert_eq!(report, Some(Settlement::Held(Held(expected))));
        assert_eq!(writer.sequence(), 2);
        drop(writer);
        std::fs::remove_dir_all(path)
    }

    #[test]
    fn opening_checks_mode_even_if_the_outer_fields_match() -> io::Result<()> {
        let id = [1; 16];
        let key = checkpoint_step::standalone_key();
        let mut db = MemoryDatabase::create(id, key);
        let metadata = rtdb_value::codec::image(&CheckpointSequence { sequence: checkpoint_step::stamped(0) });
        let encode = |db: &MemoryDatabase| -> io::Result<Vec<u8>> {
            let image = db.export_full_snapshot_bytes().map_err(io::Error::other)?;
            let mut bytes = Vec::new();
            Checkpoint { database: id, host_key: key, metadata: &metadata, image: &image }.write(b"MIRROR01", &mut bytes)?;
            Ok(bytes)
        };
        let local = encode(&db)?;
        Restored::read(b"MIRROR01", &local, Opening::Independent { id, key })?;
        assert!(Restored::read(b"MIRROR01", &local, Opening::Installation).is_err());
        let mut directory = ManagedFamilies::default();
        directory.register_root(&db, None).map_err(io::Error::other)?;
        let managed = encode(&db)?;
        Restored::read(b"MIRROR01", &managed, Opening::Installation)?;
        assert!(Restored::read(b"MIRROR01", &managed, Opening::Independent { id, key }).is_err());
        let mut writer = WriterRegister::detached(Standing::<_, u64, ()>::serving(Initial(id)));
        writer.bind(&db).map_err(io::Error::other)?;
        let fence = db.family_cut();
        writer.suspend(&directory, &mut db, Initial(id), fence, 42).unwrap();
        assert!(Restored::read(b"MIRROR01", &encode(&db)?, Opening::Installation).is_err());
        Ok(())
    }

    #[test]
    fn installation_restores_the_unpinned_prefix_and_exact_cursor_beyond_it() -> io::Result<()> {
        let id = [1; 16];
        let key = [9; 32];
        let mut db = MemoryDatabase::create(id, key);
        db.witness_time(Timestamp(0));
        db.release_feed_pin(1, b"reader", Timestamp(1)).map_err(io::Error::other)?;
        let cursor = ChangeCursor::Commit(Version(1));
        let pin = db.enroll_cursor(cursor, 2, b"reader", Timestamp(2), None).map_err(io::Error::other)?;
        db.witness_time(Timestamp(3));
        let mut directory = ManagedFamilies::default();
        directory.register_root(&db, None).map_err(io::Error::other)?;
        let image = db.export_full_snapshot_bytes().map_err(io::Error::other)?;
        let mut metadata = rtdb_value::codec::image(&CheckpointSequence { sequence: checkpoint_step::stamped(4) });
        metadata.extend_from_slice(b"host");
        let encode = |host_key| -> io::Result<Vec<u8>> {
            let mut bytes = Vec::new();
            Checkpoint { database: id, host_key, metadata: &metadata, image: &image }.write(b"MIRROR01", &mut bytes)?;
            Ok(bytes)
        };
        let bytes = encode(key)?;
        let restored = Restored::read(b"MIRROR01", &bytes, Opening::Installation)?;
        assert_eq!(restored.sequence, 4);
        assert_eq!(restored.metadata, b"host");
        let mut opened = restored.database;
        assert!(opened.seal().is_err());
        assert_eq!(opened.storage_witness(), Some(Timestamp(3)));
        assert_eq!(opened.cut(), db.cut());
        assert_eq!(opened.retained_floor(), Version(0));
        assert!(opened.enroll_cursor(cursor, 2, b"reader", Timestamp(4), None).is_err());
        let mut restored_directory = ManagedFamilies::default();
        restored_directory.register_root(&opened, None).map_err(io::Error::other)?;
        let mut writer = WriterRegister::detached(Standing::<_, u64, ()>::serving(Initial(id)));
        writer.bind(&opened).map_err(io::Error::other)?;
        let permit = writer.write_permit(&opened, Initial(id)).map_err(io::Error::other)?;
        let resumed = restored_directory.control_registered(permit, &mut opened, |db| {
            db.enroll_cursor(cursor, 2, b"reader", Timestamp(4), None)
        }).map_err(io::Error::other)?.map_err(io::Error::other)?;
        assert_eq!(resumed.enrollment(), pin.enrollment());
        assert_eq!(opened.cut(), db.cut());
        let raised = opened.reclaim(db.cut().basis.version()).map_err(io::Error::other)?;
        assert_eq!(raised.floor.basis.version(), Version(1));
        assert_eq!(raised.clamp.map(|reason| reason.at), Some(1));
        assert!(Restored::read(b"MIRROR01", &encode([8; 32])?, Opening::Installation).is_err());
        Ok(())
    }
}
