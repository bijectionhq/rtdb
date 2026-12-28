//! Opaque host projections. Only a live, admitted writer can lend a projection.
//! A failed turn drops its answers. Recovery settles physical evidence before
//! repair and never uses that evidence to manufacture a logical answer.
use std::{cell::RefCell, collections::BTreeMap, io, num::NonZeroU64, sync::Arc, time::Duration};

use rtdb_domain::lapse::WitnessedLower;
use rtdb_journal::Expectation;
use rtdb_local_log::Directory;
use rtdb_typed_memory::{
    durable::{
        DecisionOutcome, FamilyError, FamilyMetadata, GroupFailure, Installation, Installed, InstalledSession,
        ManagedFamilyDirectory, PendingReply, Recovery, RotationError, Transition,
    },
    memory::{CollectionPace, MemoryDatabase, RetentionPolicy, family::ManagedFamilies},
};
use rtdb_typed_model::purge::ErasureState;
use rtdb_storage_encoding::coord::{TimedCut, Version};
use rtdb_value::timestamp::Timestamp;
use zeroize::Zeroizing;

use crate::maintenance::{Failure, Maintenance, Probe};
use self::{registered_step::ClockWork, registered_w46_step::Replayed};

mod registered_step;
mod registered_w41_step;
mod registered_w46_step;

struct Site {
    directory: Directory,
    id: [u8; 16],
    key: Zeroizing<[u8; 32]>,
    now: Box<dyn Fn() -> Timestamp + Send + Sync>,
}

enum Writer<T> {
    Live(T),
    Reopen(Option<Expectation>),
}

impl<T> Writer<T> {
    fn resume(&mut self, open: impl FnOnce(&mut Option<Expectation>) -> io::Result<T>) -> io::Result<&mut T> {
        if let Self::Reopen(pending) = self {
            *self = Self::Live(open(pending)?);
        }
        match self {
            Self::Live(writer) => Ok(writer),
            Self::Reopen(_) => Err(io::ErrorKind::NotConnected.into()),
        }
    }
}

/// A host supplies only its own projection codec. The checkpoint bound includes
/// all growth possible during retention and removal of erased material.
pub trait HostProjection: Sized {
    fn load(cut: TimedCut, token_key: [u8; 32], bytes: &[u8]) -> io::Result<Self>;
    /// Apply a submitted or registered contribution. Clock and retention work carry no contribution.
    fn apply(&mut self, before: TimedCut, after: TimedCut, bytes: &[u8]) -> io::Result<()>;
    fn bound(&self) -> io::Result<usize>;
    fn encode(&self) -> io::Result<Vec<u8>>;
}

struct Replay<P>(P);

impl<P: HostProjection> Recovery for Replay<P> {
    type Error = io::Error;
    fn checkpoint_host_bytes(&self) -> io::Result<usize> { self.0.bound() }
    fn project(&mut self, _: &MemoryDatabase, step: Transition, installed: Installed, bytes: &[u8]) -> io::Result<()> {
        let contributes = match installed {
            Installed::Submission { .. } | Installed::Register => true,
            Installed::Stationary | Installed::Collection(_) => false,
        };
        match registered_w46_step::replayed(contributes, bytes.is_empty()) {
            Replayed::Applied => self.0.apply(step.before(), step.after(), bytes),
            Replayed::Kept => Ok(()),
            Replayed::Refused => Err(io::ErrorKind::InvalidData.into()),
        }
    }
}

struct InstalledWriter<P> {
    session: InstalledSession,
    projection: P,
}

/// A missing registered site never implies permission to recreate it.
pub enum RegisteredOpening<'a> {
    Create { token_key: [u8; 32], metadata: &'a [u8] },
    Open,
}

pub struct Registered<P> {
    site: Site,
    writer: Writer<InstalledWriter<P>>,
    maintenance: Maintenance,
}

impl<P: HostProjection> Registered<P> {
    pub fn open(
        directory: impl AsRef<std::path::Path>, id: [u8; 16], wrapping: [u8; 32], opening: RegisteredOpening<'_>,
        now: impl Fn() -> Timestamp + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let site = Site { directory: Directory::new(directory), id, key: Zeroizing::new(wrapping), now: Box::new(now) };
        let mut pending = None;
        let live = Self::recover(&site, opening, &mut pending).or_else(|error| {
            if pending.is_none() { return Err(error); }
            Self::recover(&site, RegisteredOpening::Open, &mut pending)
        })?;
        Ok(Self { site, writer: Writer::Live(live), maintenance: Maintenance::default() })
    }

    fn recover(site: &Site, opening: RegisteredOpening<'_>, pending: &mut Option<Expectation>) -> io::Result<InstalledWriter<P>> {
        let directory = site.directory.clone();
        let store = match opening {
            RegisteredOpening::Create { token_key, metadata } => Installation::create(directory, site.id, *site.key, token_key, metadata)?,
            RegisteredOpening::Open => Installation::open(directory, site.id, *site.key)?,
        };
        let load = |db: &MemoryDatabase, key, bytes: &[u8]| P::load(db.cut(), key, bytes).map(Replay);
        let recovered = match *pending {
            None => store.recover(load, &site.now),
            Some(expected) => store.recover_and_settle(load, &site.now, expected, |_| *pending = None),
        };
        let (session, Replay(projection)) = recovered.map_err(|error| {
            if let Some(repair) = error.get_ref().and_then(|e| e.downcast_ref::<RotationError>()) {
                *pending = repair.uncertain();
            }
            io::Error::new(error.kind(), error.to_string())
        })?;
        Ok(InstalledWriter { session, projection })
    }

    fn live(&mut self) -> io::Result<&mut InstalledWriter<P>> {
        let site = &self.site;
        self.writer.resume(|pending| Self::recover(site, RegisteredOpening::Open, pending))
    }

    pub fn observe<R>(&mut self, read: impl FnOnce(TimedCut, &P) -> R) -> io::Result<R> {
        let live = self.live()?;
        live.session.observe_source(|_| read(live.session.database().cut(), &live.projection))
    }

    pub fn is_erase_pending(&mut self, id: &[u8; 16]) -> io::Result<bool> {
        let session = &self.live()?.session;
        let _guard = session.answer_guard()?;
        session.erase_status(id).map(|state| !matches!(state, ErasureState::Purged { .. })).map_err(io::Error::other)
    }

    /// The caller receives the entire batch after its barrier or no replies.
    pub fn witness(&mut self, samples: &[WitnessedLower]) -> io::Result<Vec<bool>> {
        let mut expected = None;
        let result = witness_group(&mut self.live()?.session, samples, &mut expected);
        if result.is_err() { self.writer = Writer::Reopen(expected); }
        result
    }

    /// Advance the retained window and discharge erases under the writer's
    /// checkpoint bound. A capacity refusal waits for a changed sequence.
    pub fn maintain(&mut self, limit: NonZeroU64, window_micros: u64, lower: Option<WitnessedLower>) -> io::Result<Duration> {
        let site = &self.site;
        let InstalledWriter { session, projection } =
            self.writer.resume(|pending| Self::recover(site, RegisteredOpening::Open, pending))?;
        let session = RefCell::new(session);
        let mut expected = None;
        let (pause, result) = self.maintenance.turn(
            || rotation_due(&session.borrow(), limit),
            |probe| release_history(&mut session.borrow_mut(), probe, window_micros, lower),
            || rotate(&mut session.borrow_mut(), projection, site, &mut expected),
        );
        if registered_w46_step::reopens(expected.is_some(), session.into_inner().stopped()) {
            self.writer = Writer::Reopen(expected);
            self.maintenance = Maintenance::default();
        }
        result.map(|()| pause)
    }
}

/// Every sample in one group. `expected` takes the append whose end is not known.
fn witness_group(
    session: &mut InstalledSession, samples: &[WitnessedLower], expected: &mut Option<Expectation>,
) -> io::Result<Vec<bool>> {
    if !session.begin_group() { return Err(io::ErrorKind::NotConnected.into()); }
    let mut replies = Vec::with_capacity(samples.len());
    for &sample in samples { replies.push(witness_one(session, sample)?); }
    match session.end_group() {
        Ok(done) => {
            let _delivery = session.answer_guard()?;
            replies.into_iter().map(|reply| done.release(reply)).collect()
        }
        Err(failure) => {
            withhold(&failure, replies, expected)?;
            Err(io::Error::from(failure.kind()))
        }
    }
}

/// One sample as a turn of its own. The answer stays behind the barrier of the group.
fn witness_one(session: &mut InstalledSession, sample: WitnessedLower) -> io::Result<PendingReply<bool>> {
    let turn = session.begin_reply()?;
    let changed = session.witness(sample)?;
    match registered_step::clock_work(session.grouping()) {
        ClockWork::Group => session.flush()?,
        ClockWork::Alone => session.finish_reply(())?,
    }
    session.defer(turn, changed)
}

/// Drops the answers of a failed group and keeps the last append whose end is not known.
fn withhold(failure: &GroupFailure, replies: Vec<PendingReply<bool>>, expected: &mut Option<Expectation>) -> io::Result<()> {
    for reply in replies {
        for outcome in failure.discard(reply)? {
            if let DecisionOutcome::Unknown(claim) = outcome { *expected = Some(claim); }
        }
    }
    Ok(())
}

/// The sequence at which a new image is due.
fn rotation_due(session: &InstalledSession, limit: NonZeroU64) -> io::Result<Option<u64>> {
    let needed = registered_w41_step::needs_maintenance(
        session.stopped(), session.newest_outstanding_erase().is_some(), session.since_checkpoint(), limit.get(),
    );
    Ok((needed && session.checkpoint_due(limit)?).then(|| session.sequence()))
}

/// Advances the retained window where the probe asks for it. The answer is the sequence after that.
fn release_history(
    session: &mut InstalledSession, probe: Probe, window_micros: u64, lower: Option<WitnessedLower>,
) -> io::Result<u64> {
    if registered_w41_step::needs_collection(session.stopped(), probe == Probe::Capacity, session.newest_outstanding_erase().is_some()) {
        session.advance_retention(RetentionPolicy::Window { micros: window_micros, pace: CollectionPace::Through }, lower)?;
    }
    Ok(session.sequence())
}

/// Puts a new image in place of the journal. `expected` takes the publication whose end is not known.
fn rotate(
    session: &mut InstalledSession, projection: &impl HostProjection, site: &Site, expected: &mut Option<Expectation>,
) -> Result<(), Failure<io::Error>> {
    let bytes = projection.encode().map_err(Failure::Other)?;
    let mut rotation = session.prepare_rotation().map_err(Failure::Other)?;
    let encoded = rotation.encode(&bytes);
    // Even an abandoned capture must return its identity to the writer.
    match session.finish_rotation(rotation, &site.now) {
        Ok(_) => encoded.map_err(Failure::Other),
        Err(RotationError::Capacity) => Err(Failure::Capacity(io::ErrorKind::FileTooLarge.into())),
        Err(error) => {
            *expected = error.uncertain();
            Err(Failure::Other(io::Error::other(error.to_string())))
        }
    }
}

type Id = [u8; 16];

struct Roster {
    directory: ManagedFamilyDirectory,
    families: ManagedFamilies,
    members: BTreeMap<Id, MemoryDatabase>,
    metadata: Vec<u8>,
    evidence: BTreeMap<(Id, u64), Arc<[u8]>>,
}

/// A linked publication always includes the full admitted roster. No member
/// can be published or reopened independently of its evidence.
pub struct Linked {
    site: Site,
    writer: Writer<Roster>,
}

impl Linked {
    pub fn create(
        directory: impl AsRef<std::path::Path>, scope: Id, key: [u8; 32], roots: BTreeMap<Id, [u8; 32]>, metadata: Vec<u8>,
        now: impl Fn() -> Timestamp + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let site = Site { directory: Directory::new(directory), id: scope, key: Zeroizing::new(key), now: Box::new(now) };
        let mut families = ManagedFamilies::default();
        let mut members = BTreeMap::new();
        for (id, token) in roots {
            let db = MemoryDatabase::create(id, token);
            families.register_root(&db, None).map_err(io::Error::other)?;
            members.insert(id, db);
        }
        let projection = FamilyMetadata::changes(&families, metadata.clone(), BTreeMap::new());
        let directory = ManagedFamilyDirectory::create(
            site.directory.clone(), scope, &site.key, &families, members.iter().map(|(&id, db)| (id, db)), &projection, &site.now,
        ).map_err(|error| io::Error::other(error.to_string()))?;
        let writer = Writer::Live(Roster { directory, families, members, metadata, evidence: BTreeMap::new() });
        Ok(Self { site, writer })
    }

    pub fn open(
        directory: impl AsRef<std::path::Path>, scope: Id, key: [u8; 32], now: impl Fn() -> Timestamp + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let site = Site { directory: Directory::new(directory), id: scope, key: Zeroizing::new(key), now: Box::new(now) };
        let mut pending = None;
        let roster = Self::recover(&site, &mut pending).or_else(|error| {
            if pending.is_none() { return Err(error); }
            Self::recover(&site, &mut pending)
        })?;
        Ok(Self { site, writer: Writer::Live(roster) })
    }

    fn recover(site: &Site, pending: &mut Option<Expectation>) -> io::Result<Roster> {
        let dir = site.directory.clone();
        let opened = match *pending {
            None => ManagedFamilyDirectory::open(dir, site.id, &site.key, &site.now),
            Some(expected) => ManagedFamilyDirectory::open_and_settle(dir, site.id, &site.key, &site.now, expected, |_| *pending = None),
        };
        let (directory, state) = opened.map_err(|error| {
            if let Some(expected) = error.uncertain() { *pending = Some(expected); }
            io::Error::other(error.to_string())
        })?;
        let (families, members, metadata, evidence) = state.into_parts();
        Ok(Roster { directory, families, members, metadata, evidence })
    }

    fn live(&mut self) -> io::Result<&mut Roster> {
        let site = &self.site;
        self.writer.resume(|pending| Self::recover(site, pending))
    }

    pub fn observe<R>(&mut self, member: Id, read: impl FnOnce(TimedCut, &[u8], &BTreeMap<(Id, u64), Arc<[u8]>>) -> R) -> io::Result<R> {
        let live = self.live()?;
        let db = live.members.get(&member).ok_or(io::ErrorKind::NotFound)?;
        live.directory.observe_member(db, |_| read(db.cut(), &live.metadata, &live.evidence))
    }

    pub fn is_erase_pending(&mut self, member: Id, erase: &Id) -> io::Result<bool> {
        let live = self.live()?;
        let db = live.members.get(&member).ok_or(io::ErrorKind::NotFound)?;
        live.directory.erase_status(db, erase).map(|state| !matches!(state, ErasureState::Purged { .. })).map_err(io::Error::other)
    }

    /// Publish metadata, evidence edits and any newly collectible member history together.
    pub fn publish(
        &mut self, metadata: Vec<u8>, edits: BTreeMap<(Id, u64), Option<Arc<[u8]>>>, floors: BTreeMap<Id, Version>,
    ) -> io::Result<()> {
        let site = &self.site;
        let live = self.writer.resume(|pending| Self::recover(site, pending))?;
        let result = (|| -> Result<(), FamilyError> {
            for (id, target) in floors {
                let db = live.members.get_mut(&id).ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
                db.reclaim(target).map_err(io::Error::other)?;
                live.families.trim_member(db).map_err(io::Error::other)?;
            }
            let projection = FamilyMetadata::changes(&live.families, metadata.clone(), edits.clone());
            live.directory.publish(&live.families, live.members.iter().map(|(&id, db)| (id, db)), &projection, &site.now)?;
            let _guard = live.directory.answer_guard()?;
            live.metadata = metadata;
            for (key, edit) in edits {
                match edit {
                    Some(bytes) => { live.evidence.insert(key, bytes); }
                    None => { live.evidence.remove(&key); }
                }
            }
            Ok(())
        })();
        self.finish(result)
    }

    pub fn compact(&mut self) -> io::Result<()> {
        let result = self.live()?.directory.checkpoint();
        self.finish(result)
    }

    fn finish(&mut self, result: Result<(), FamilyError>) -> io::Result<()> {
        result.map_err(|error| {
            self.writer = Writer::Reopen(error.uncertain());
            io::Error::other(error.to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Projection(Vec<u8>);

    impl HostProjection for Projection {
        fn load(_: TimedCut, key: [u8; 32], bytes: &[u8]) -> io::Result<Self> {
            assert_eq!(key, [3; 32]);
            Ok(Self(bytes.to_vec()))
        }
        fn bound(&self) -> io::Result<usize> { Ok(64) }
        fn apply(&mut self, _: TimedCut, _: TimedCut, host: &[u8]) -> io::Result<()> {
            assert!(host.is_empty());
            Ok(())
        }
        fn encode(&self) -> io::Result<Vec<u8>> { Ok(self.0.clone()) }
    }

    #[test]
    fn registered_group_replays_once_and_compacts_under_the_same_guard() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let open = |opening| Registered::<Projection>::open(
            temp.path().join("store"), [1; 16], [2; 32], opening, || Timestamp(30),
        );
        let mut db = open(RegisteredOpening::Create { token_key: [3; 32], metadata: b"class" })?;
        let birth = db.live()?.session.observe_source(|s| s.incarnation())?;
        assert!(birth.is_some());
        let samples = [17, 18].map(|time| WitnessedLower::from_persisted_widened(Timestamp(time)));
        assert_eq!(db.witness(&samples)?, [true, true]);
        drop(db);
        let mut db = open(RegisteredOpening::Open)?;
        assert_eq!(db.live()?.session.since_checkpoint(), 2);
        db.maintain(NonZeroU64::MIN, 50, None)?;
        drop(db);
        let mut db = open(RegisteredOpening::Open)?;
        assert_eq!(db.live()?.session.sequence(), 2);
        assert_eq!(db.live()?.session.since_checkpoint(), 0);
        assert_eq!(db.live()?.session.observe_source(|s| s.incarnation())?, birth);
        assert_eq!(db.observe(|_, p| p.0.clone())?, b"class");
        Ok(())
    }

    #[test]
    fn linked_projection_survives_compaction_and_a_rejected_member() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let path = || temp.path().join("family");
        let root = [1; 16];
        let now = || Timestamp(30);
        let mut db = Linked::create(path(), root, [2; 32], BTreeMap::from([(root, [3; 32])]), vec![], now)?;
        db.publish(vec![4], BTreeMap::new(), BTreeMap::new())?;
        assert!(db.publish(vec![5], BTreeMap::new(), BTreeMap::from([([6; 16], Version(0))])).is_err());
        assert_eq!(db.observe(root, |_, bytes, _| bytes.to_vec())?, [4]);
        db.compact()?;
        drop(db);
        let mut db = Linked::open(path(), root, [2; 32], now)?;
        assert_eq!(db.observe(root, |_, bytes, _| bytes.to_vec())?, [4]);
        Ok(())
    }
}
