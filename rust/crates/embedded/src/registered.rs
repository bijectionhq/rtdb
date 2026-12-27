//! An installation supplies its own clock and projection. The single
//! database and linked family use their existing native publication owners.
//! No decision, replay rule or physical receipt is interpreted here.
use std::{io, num::NonZeroU64};

use rtdb_history::history_pin::RaisedFloor;
use rtdb_typed_model::{purge::ErasureState, query::Query};
use rtdb_typed_engine::read::{ReadRefusal, WorkClock};
use rtdb_typed_memory::{
    durable::{
        AnswerEpoch, FamilyCommit, FamilyError, FamilyMetadata, FamilyState,
        GroupCompletion, GroupFailure, Installation, InstalledSession, LocalSubmission, ManagedFamilyDirectory,
        PendingReply, Projection, Published, Recovery, ReplyTurn, Rotation, RotationError,
        Submission, Transition, transitions::Source,
    },
    memory::{
        MemoryDatabase, MemoryRead, ReadOptions, RetentionPolicy,
        family::{ManagedFamilies, Registered as RegisteredWriters, register::FiringPermit},
    },
};
use {rtdb_value::{coord::{TimedCut, Version}, error::Anomaly, timestamp::Timestamp}, rtdb_domain::{scope::ScopeFilter, table_versions::VersionRefusal, lapse::WitnessedLower}};

use rtdb_journal::{AnswerGuard, Expectation, JournalDirectory, Settlement};
use crate::{EmbeddedDatabase, run_inline};
use self::registered_step::ClockWork;

mod registered_step;
mod registered_w41_step;

type Clock = Box<dyn Fn() -> Timestamp + Send + Sync>;

/// A missing registered site never implies permission to recreate it.
pub enum RegisteredOpening<'a> {
    Create { token_key: [u8; 32], metadata: &'a [u8] },
    Open,
    /// Report the exact physical operation under the keeper guard after
    /// validated replay and before repair can retire its evidence.
    Settle { expected: Expectation, report: Box<dyn FnOnce(Settlement) + 'a> },
}

/// A registered writer has one checkpoint, WAL, group and answer epoch.
/// The clock samples physical removal only after the durable barrier.
pub struct Registered {
    session: InstalledSession,
    now: Clock,
}

impl EmbeddedDatabase<Registered> {
    /// Recover the private host projection in the same pass as the typed
    /// database. A rejected projection admits neither the writer nor a reply.
    pub fn open_registered<T: Recovery>(
        directory: impl JournalDirectory, id: [u8; 16], wrapping: [u8; 32], opening: RegisteredOpening<'_>,
        now: impl Fn() -> Timestamp + Send + Sync + 'static,
        load: impl FnOnce(&MemoryDatabase, [u8; 32], &[u8]) -> Result<T, T::Error>,
    ) -> Result<(Self, T), T::Error>
    where T::Error: From<RotationError> {
        let (session, projection) = match opening {
            RegisteredOpening::Create { token_key, metadata } =>
                Installation::create(directory, id, wrapping, token_key, metadata)?.recover(load, &now)?,
            RegisteredOpening::Open =>
                Installation::open(directory, id, wrapping)?.recover(load, &now)?,
            RegisteredOpening::Settle { expected, report } =>
                Installation::open(directory, id, wrapping)?.recover_and_settle(load, &now, expected, report)?,
        };
        Ok((Self { owner: Registered { session, now: Box::new(now) } }, projection))
    }

    /// The caller serializes access and holds an answer guard through live
    /// copy-out. The writer lends no mutable database or unguarded source.
    pub fn database(&self) -> &MemoryDatabase { self.owner.session.database() }
    pub fn answer_guard(&self) -> io::Result<AnswerGuard> { self.owner.session.answer_guard() }
    pub fn observe_source<R>(&self, read: impl FnOnce(&dyn Source) -> R) -> io::Result<R> {
        self.owner.session.observe_source(read)
    }

    pub fn answer_epoch(&self) -> AnswerEpoch { self.owner.session.answer_epoch() }
    pub fn accepts_answer(&self, epoch: &AnswerEpoch) -> bool { self.owner.session.accepts_answer(epoch) }
    pub fn sequence(&self) -> u64 { self.owner.session.sequence() }
    pub fn since_checkpoint(&self) -> u64 { self.owner.session.since_checkpoint() }
    pub fn stopped(&self) -> bool { self.owner.session.stopped() }
    pub fn stop(&mut self) { self.owner.session.stop(); }
    pub fn idle(&self) -> bool { self.owner.session.idle() }

    /// Every turn, including a retry or refusal, must defer its value until
    /// the matching group completes. A failed barrier releases no values.
    #[must_use]
    pub fn begin_group(&mut self) -> bool { self.owner.session.begin_group() }
    pub fn begin_reply(&mut self) -> io::Result<ReplyTurn> { self.owner.session.begin_reply() }
    pub fn defer<T>(&mut self, turn: ReplyTurn, value: T) -> io::Result<PendingReply<T>> {
        self.owner.session.defer(turn, value)
    }
    pub fn end_group(&mut self) -> Result<GroupCompletion, GroupFailure> { self.owner.session.end_group() }

    /// Settle outstanding clock work before projecting a turn. In a group
    /// the caller must still defer the provisional answer with its ReplyTurn.
    pub fn settle_turn(&mut self) -> io::Result<()> {
        match registered_step::clock_work(self.owner.session.grouping()) {
            ClockWork::Group => self.owner.session.flush(),
            ClockWork::Alone => self.owner.session.finish_reply(()),
        }
    }

    pub fn submit_projected<T>(
        &mut self, input: LocalSubmission<'_>,
        project: impl FnOnce(&Submission) -> io::Result<Projection<T>>,
    ) -> io::Result<Result<Published<T>, VersionRefusal>> {
        self.owner.session.submit(input, project)
    }

    pub fn register<T>(
        &mut self, metadata: &[u8], checkpoint_bytes: impl FnOnce(TimedCut, [u8; 32]) -> io::Result<usize>,
        apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>,
    ) -> io::Result<(Result<T, Anomaly>, Transition)> {
        self.owner.session.register(metadata, checkpoint_bytes, apply)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn read_inline(
        &mut self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize,
        options: ReadOptions, now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, ReadRefusal>> {
        run_inline(self.owner.session.read_with_options(queries, at, scope, budget, options, now, clock))
            .map_err(io::Error::other)?
    }

    pub fn witness(&mut self, lower: WitnessedLower) -> io::Result<bool> { self.owner.session.witness(lower) }
    pub fn collect(&mut self, target: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.owner.session.collect(target)
    }
    pub fn fire_registered(&mut self, permit: FiringPermit) -> io::Result<Result<(), Anomaly>> {
        self.owner.session.fire_registered(permit)
    }
    pub fn is_erase_pending(&self, id: &[u8; 16]) -> Result<bool, Anomaly> {
        self.owner.session.erase_status(id).map(|state| !matches!(state, ErasureState::Purged { .. }))
    }
    pub fn newest_outstanding_erase(&self) -> Option<Version> { self.owner.session.newest_outstanding_erase() }
    pub fn advance_retention(&mut self, policy: RetentionPolicy, lower: Option<WitnessedLower>) -> io::Result<()> {
        self.owner.session.advance_retention(policy, lower)
    }
    /// A retained key can require another poll even when recopying the
    /// current image would discharge no obligations.
    pub fn needs_maintenance(&self, limit: NonZeroU64) -> bool {
        registered_w41_step::needs_maintenance(
            self.stopped(), self.newest_outstanding_erase().is_some(), self.since_checkpoint(), limit.get(),
        )
    }

    pub fn needs_collection(&self, probe: crate::maintenance::Probe) -> bool {
        registered_w41_step::needs_collection(
            self.stopped(), probe == crate::maintenance::Probe::Capacity, self.newest_outstanding_erase().is_some(),
        )
    }

    pub fn checkpoint_due(&self, limit: NonZeroU64) -> io::Result<bool> { self.owner.session.checkpoint_due(limit) }
    pub fn prepare_rotation(&mut self) -> io::Result<Rotation> { self.owner.session.prepare_rotation() }
    pub fn finish_rotation(&mut self, rotation: Rotation) -> Result<Option<Expectation>, RotationError> {
        self.owner.session.finish_rotation(rotation, &self.owner.now)
    }
    pub fn settle_commit(&self, expected: Expectation) -> io::Result<Settlement> {
        self.owner.session.settle_commit(expected)
    }

    #[cfg(feature = "test-support")]
    pub fn sync_count(&self) -> usize { self.owner.session.sync_count() }
    #[cfg(feature = "test-support")]
    pub fn sync_failure(&self) -> bool { self.owner.session.sync_failure() }
    #[cfg(feature = "test-support")]
    pub fn simulate_sync(&mut self, count: usize, fail: bool) { self.owner.session.simulate_sync(count, fail); }
}

/// Linked registered writers publish their roster, members and opaque
/// evidence edits through a single guarded family directory.
pub struct Linked {
    directory: ManagedFamilyDirectory,
    now: Clock,
}

impl EmbeddedDatabase<Linked> {
    pub fn create_linked<'a>(
        directory: impl JournalDirectory, scope: [u8; 16], key: &[u8; 32],
        families: &ManagedFamilies, members: impl IntoIterator<Item = ([u8; 16], &'a MemoryDatabase)>,
        metadata: &FamilyMetadata, now: impl Fn() -> Timestamp + Send + Sync + 'static,
    ) -> Result<Self, FamilyError> {
        let directory = ManagedFamilyDirectory::create(directory, scope, key, families, members, metadata, &now)?;
        Ok(Self { owner: Linked { directory, now: Box::new(now) } })
    }

    pub fn open_linked(
        directory: impl JournalDirectory, scope: [u8; 16], key: &[u8; 32],
        now: impl Fn() -> Timestamp + Send + Sync + 'static,
    ) -> Result<(Self, FamilyState<RegisteredWriters>), FamilyError> {
        let (directory, state) = ManagedFamilyDirectory::open(directory, scope, key, &now)?;
        Ok((Self { owner: Linked { directory, now: Box::new(now) } }, state))
    }

    pub fn open_linked_and_settle(
        directory: impl JournalDirectory, scope: [u8; 16], key: &[u8; 32],
        now: impl Fn() -> Timestamp + Send + Sync + 'static, expected: Expectation, report: impl FnOnce(Settlement),
    ) -> Result<(Self, FamilyState<RegisteredWriters>), FamilyError> {
        let (directory, state) = ManagedFamilyDirectory::open_and_settle(directory, scope, key, &now, expected, report)?;
        Ok((Self { owner: Linked { directory, now: Box::new(now) } }, state))
    }

    pub fn scope(&self) -> [u8; 16] { self.owner.directory.scope() }
    pub fn stopped(&self) -> bool { self.owner.directory.stopped() }
    pub fn stop(&mut self) { self.owner.directory.stop(); }
    pub fn sequence(&self) -> u64 { self.owner.directory.sequence() }
    pub fn answer_guard(&self) -> io::Result<AnswerGuard> { self.owner.directory.answer_guard() }
    pub fn observe_member<R>(&self, db: &MemoryDatabase, read: impl FnOnce(&dyn Source) -> R) -> io::Result<R> {
        self.owner.directory.observe_member(db, read)
    }
    pub fn is_erase_pending(&self, db: &MemoryDatabase, id: &[u8; 16]) -> Result<bool, Anomaly> {
        self.owner.directory.erase_status(db, id).map(|state| !matches!(state, ErasureState::Purged { .. }))
    }
    pub fn settle(&self, expected: Expectation) -> io::Result<Settlement> { self.owner.directory.settle(expected) }
    pub fn checkpoint(&mut self) -> Result<(), FamilyError> { self.owner.directory.checkpoint() }
    pub fn publish<'a>(
        &mut self, families: &ManagedFamilies, members: impl IntoIterator<Item = ([u8; 16], &'a MemoryDatabase)>,
        metadata: &FamilyMetadata,
    ) -> Result<FamilyCommit, FamilyError> {
        self.owner.directory.publish(families, members, metadata, &self.owner.now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Directory;
    use rtdb_typed_memory::durable::Installed;

    struct ProjectionState {
        checkpoint: Vec<u8>,
        decisions: usize,
    }

    impl Recovery for ProjectionState {
        type Error = io::Error;
        fn checkpoint_host_bytes(&self) -> io::Result<usize> { Ok(64) }
        fn project(&mut self, _: &MemoryDatabase, _: Transition, installed: Installed, host: &[u8]) -> io::Result<()> {
            assert!(matches!(installed, Installed::Stationary));
            assert!(host.is_empty());
            self.decisions += 1;
            Ok(())
        }
    }

    #[test]
    fn registered_group_replays_once_and_source_never_lends_provisional_state() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let open = |opening| EmbeddedDatabase::open_registered(
            Directory::new(temp.path().join("store")), [1; 16], [2; 32], opening, || Timestamp(30),
            |_, key, bytes| {
                assert_eq!(key, [3; 32]);
                Ok(ProjectionState { checkpoint: bytes.to_vec(), decisions: 0 })
            },
        );
        let (mut db, initial) = open(RegisteredOpening::Create { token_key: [3; 32], metadata: b"class" })?;
        assert_eq!(initial.checkpoint, b"class");
        let birth = db.observe_source(|s| s.incarnation())?;
        assert!(birth.is_some());
        assert!(db.begin_group());
        let mut pending = Vec::new();
        for time in [17, 18] {
            let turn = db.begin_reply()?;
            assert!(db.witness(WitnessedLower::from_persisted_widened(Timestamp(time)))?);
            db.settle_turn()?;
            pending.push(db.defer(turn, time)?);
            assert!(db.observe_source(|_| ()).is_err());
        }
        let completed = db.end_group()?;
        for (reply, time) in pending.into_iter().zip([17, 18]) {
            assert_eq!(completed.release(reply)?, time);
        }
        assert_eq!(db.sequence(), 2);
        drop(db);
        let (mut db, recovered) = open(RegisteredOpening::Open)?;
        assert_eq!(recovered.checkpoint, b"class");
        assert_eq!(recovered.decisions, 2);
        assert_eq!(db.observe_source(|s| s.incarnation())?, birth);
        let mut rotation = db.prepare_rotation()?;
        rotation.encode(b"class and custody")?;
        assert!(db.finish_rotation(rotation)?.is_some());
        drop(db);
        let (db, rotated) = open(RegisteredOpening::Open)?;
        assert_eq!(rotated.checkpoint, b"class and custody");
        assert_eq!(rotated.decisions, 0);
        assert_eq!(db.sequence(), 2);
        assert_eq!(db.observe_source(|s| s.incarnation())?, birth);
        Ok(())
    }
}
