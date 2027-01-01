//! Host-owned projections and rosters. Only the local journal owns durable publication.
use std::{collections::BTreeMap, io, num::NonZeroU64, sync::Arc, time::Duration};

use rtdb_domain::lapse::WitnessedLower;
use rtdb_effects::Effects;
use crate::journal::contract::{CommitError, Expectation, Journal};
use crate::site::Kind;
use std::path::PathBuf;
use rtdb_storage_encoding::coord::{TimedCut, Version};
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::{engine::Engine, fold_step, limits_step, local::{decode, encode}, maintenance::{Failure, Maintenance}};

mod registered_step;
mod registered_w41_step;
mod registered_w46_step;

type Id = [u8; 16];

struct Site {
    directory: PathBuf,
    id: [u8; 16],
    key: Zeroizing<[u8; 32]>,
    effects: Effects,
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
    fn load(cut: TimedCut, token_key: &Zeroizing<[u8; 32]>, bytes: &[u8]) -> io::Result<Self>;
    /// Apply a submitted or registered contribution. Clock and retention work carry no contribution.
    fn apply(&mut self, before: TimedCut, after: TimedCut, bytes: &[u8]) -> io::Result<()>;
    fn bound(&self) -> io::Result<usize>;
    fn encode(&self) -> io::Result<Vec<u8>>;
}

/// A missing registered site never implies permission to recreate it.
pub enum RegisteredOpening<'a> {
    Create { token_key: Zeroizing<[u8; 32]>, metadata: &'a [u8] },
    Open,
}


impl Site {
    fn open(&self, kind: Kind, pending: &mut Option<Expectation>) -> io::Result<Box<dyn Journal>> {
        let journal = crate::journal::open(&self.directory, kind, self.id, &self.key, self.effects.clone())?;
        if let Some(expected) = *pending {
            journal.settle(expected)?;
            *pending = None;
        }
        Ok(journal)
    }
}

fn uncertain(error: &io::Error) -> Option<Expectation> {
    match error.get_ref()?.downcast_ref::<CommitError>()? {
        CommitError::Unknown(expected, _) => Some(*expected),
        CommitError::Refused(_) => None,
    }
}

fn engine(id: Id, key: &Zeroizing<[u8; 32]>, effects: &Effects) -> io::Result<Engine> {
    Engine::open(id, key.clone(), effects, crate::local::DEFAULT_IMAGE_LIMIT).map_err(io::Error::other)
}

// Only the registered journal may serialize these keys. Keep zeroize's workspace-wide serde feature off.
fn write_key<S: serde::Serializer>(key: &Zeroizing<[u8; 32]>, serializer: S) -> Result<S::Ok, S::Error> {
    (**key).serialize(serializer)
}

fn read_key<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Zeroizing<[u8; 32]>, D::Error> {
    let mut key = Zeroizing::new([0; 32]);
    <[u8; 32]>::deserialize_in_place(deserializer, &mut *key)?;
    Ok(key)
}

fn write_roots<S: serde::Serializer>(roots: &BTreeMap<Id, Zeroizing<[u8; 32]>>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_map(roots.iter().map(|(id, key)| (id, &**key)))
}

fn read_roots<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<Id, Zeroizing<[u8; 32]>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(transparent)]
    struct RootKey(#[serde(deserialize_with = "read_key")] Zeroizing<[u8; 32]>);

    let roots = BTreeMap::<Id, RootKey>::deserialize(deserializer)?;
    Ok(roots.into_iter().map(|(id, key)| (id, key.0)).collect())
}

fn encode_secret(value: &impl Serialize) -> io::Result<Zeroizing<Vec<u8>>> {
    encode(value).map(Zeroizing::new)
}

#[derive(Serialize, Deserialize)]
struct Image {
    #[serde(serialize_with = "write_key", deserialize_with = "read_key")]
    token: Zeroizing<[u8; 32]>,
    metadata: Vec<u8>,
    lower: Option<i64>,
    sequence: u64,
}

struct Installed<P> {
    journal: Box<dyn Journal>,
    image: Image,
    checkpoint: u64,
    db: Engine,
    projection: P,
}

impl<P: HostProjection> Installed<P> {
    fn recover(site: &Site, journal: Box<dyn Journal>) -> io::Result<Self> {
        let mut image: Image = decode(journal.root().1)?;
        let checkpoint = image.sequence;
        journal.replay(&mut |_, bytes| {
            let (sequence, lower): (u64, i64) = decode(bytes)?;
            let newer = fold_step::newer(image.lower, lower);
            if !registered_w46_step::replay_advances(image.sequence, sequence, newer) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            image.sequence = sequence;
            image.lower = Some(lower);
            Ok(())
        })?;
        let mut db = engine(site.id, &image.token, &site.effects)?;
        if let Some(at) = image.lower {
            db.state.fold_control(|head| Ok(head.witnessed(Timestamp(at)))).map_err(io::Error::other)?;
        }
        let projection = P::load(db.cut(), &image.token, &image.metadata)?;
        Ok(Self { journal, image, checkpoint, db, projection })
    }

    fn apply_sample(next: &mut Engine, at: Timestamp) -> io::Result<bool> {
        let changed = fold_step::newer(next.storage_witness().map(|held| held.0), at.0);
        if changed {
            next.state.fold_control(|head| Ok(head.witnessed(at))).map_err(io::Error::other)?;
        }
        Ok(changed)
    }

    fn witness(&mut self, samples: &[WitnessedLower]) -> io::Result<Vec<bool>> {
        let mut next = self.db.clone();
        let mut sequence = self.image.sequence;
        let mut replies = Vec::with_capacity(samples.len());
        for sample in samples {
            let changed = Self::apply_sample(&mut next, sample.as_timestamp())?;
            sequence = registered_step::clock_work(sequence, changed).ok_or(io::ErrorKind::InvalidData)?;
            replies.push(changed);
        }
        if crate::storage_step::publish_clock(self.image.sequence, sequence) {
            let lower = next.storage_witness().ok_or(io::ErrorKind::InvalidData)?.0;
            self.journal.append(&encode(&(sequence, lower))?)?;
            self.db = next;
            self.image.lower = Some(lower);
            self.image.sequence = sequence;
        }
        let _guard = self.journal.answer_guard()?;
        Ok(replies)
    }

    fn rotate(&mut self) -> Result<(), Failure<io::Error>> {
        let bound = self.projection.bound().map_err(Failure::Other)?;
        let metadata = self.projection.encode().map_err(Failure::Other)?;
        if !limits_step::fits(metadata.len() as u64, bound as u64) { return Err(Failure::Capacity(io::ErrorKind::FileTooLarge.into())); }
        self.image.metadata = metadata;
        let image = encode_secret(&self.image).map_err(Failure::Other)?;
        if !limits_step::fits(image.len() as u64, self.journal.object_limit() as u64) { return Err(Failure::Capacity(io::ErrorKind::FileTooLarge.into())); }
        self.journal.checkpoint(self.journal.end(), &image).map_err(Failure::Other)?;
        self.checkpoint = self.image.sequence;
        Ok(())
    }
}

pub struct Registered<P> {
    site: Site,
    writer: Writer<Installed<P>>,
    maintenance: Maintenance,
}

impl<P: HostProjection> Registered<P> {
    pub fn open(
        directory: impl AsRef<std::path::Path>, id: Id, wrapping: [u8; 32], opening: RegisteredOpening<'_>,
        effects: Effects,
    ) -> io::Result<Self> {
        let site = Site { directory: directory.as_ref().to_owned(), id, key: Zeroizing::new(wrapping), effects };
        let journal = match opening {
            RegisteredOpening::Create { token_key, metadata } => {
                let image = Image { token: token_key, metadata: metadata.to_vec(), sequence: 0, lower: None };
                crate::journal::create(&site.directory, Kind::Installation, id, &site.key, site.effects.clone(), &encode_secret(&image)?)?
            }
            RegisteredOpening::Open => site.open(Kind::Installation, &mut None)?,
        };
        let installed = Installed::recover(&site, journal)?;
        Ok(Self { site, writer: Writer::Live(installed), maintenance: Maintenance::default() })
    }

    fn live(&mut self) -> io::Result<&mut Installed<P>> {
        let site = &self.site;
        self.writer.resume(|pending| Installed::recover(site, site.open(Kind::Installation, pending)?))
    }

    pub fn observe<R>(&mut self, read: impl FnOnce(TimedCut, &P) -> R) -> io::Result<R> {
        let live = self.live()?;
        let _guard = live.journal.answer_guard()?;
        Ok(read(live.db.cut(), &live.projection))
    }

    pub fn is_erase_pending(&mut self, id: &Id) -> io::Result<bool> {
        let live = self.live()?;
        let _guard = live.journal.answer_guard()?;
        live.db.erase_pending(id).map_err(io::Error::other)
    }

    pub fn witness(&mut self, samples: &[WitnessedLower]) -> io::Result<Vec<bool>> {
        let result = self.live()?.witness(samples);
        if let Err(error) = &result { self.writer = Writer::Reopen(uncertain(error)); }
        result
    }

    pub fn maintain(&mut self, limit: NonZeroU64, _window_micros: u64, lower: Option<WitnessedLower>) -> io::Result<Duration> {
        if let Some(sample) = lower { self.witness(&[sample])?; }
        let site = &self.site;
        let live = self.writer.resume(|pending| Installed::recover(site, site.open(Kind::Installation, pending)?))?;
        let sequence = live.image.sequence;
        let since = registered_w41_step::since_checkpoint(sequence, live.checkpoint).ok_or(io::ErrorKind::InvalidData)?;
        let due = registered_w41_step::needs_maintenance(since, limit.get());
        let (pause, result) = self.maintenance.turn(|| Ok(due.then_some(sequence)), |_| Ok(sequence), || live.rotate());
        if let Err(error) = &result { self.writer = Writer::Reopen(uncertain(error)); }
        result.map(|()| pause)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Roster {
    #[serde(serialize_with = "write_roots", deserialize_with = "read_roots")]
    roots: BTreeMap<Id, Zeroizing<[u8; 32]>>,
    metadata: Vec<u8>,
    evidence: BTreeMap<(Id, u64), Arc<[u8]>>,
}

struct Family {
    journal: Box<dyn Journal>,
    members: BTreeMap<Id, Engine>,
    roster: Roster,
}

impl Family {
    fn edited_roster(&self, metadata: Vec<u8>, edits: BTreeMap<(Id, u64), Option<Arc<[u8]>>>) -> io::Result<Roster> {
        let mut next = self.roster.clone();
        next.metadata = metadata;
        for (key, edit) in edits {
            if !self.members.contains_key(&key.0) { return Err(io::ErrorKind::NotFound.into()); }
            match edit {
                Some(bytes) => { next.evidence.insert(key, bytes); }
                None => { next.evidence.remove(&key); }
            }
        }
        Ok(next)
    }

    fn check_floors(&self, floors: BTreeMap<Id, Version>) -> io::Result<()> {
        for (id, target) in floors {
            let head = self.members.get(&id).map(|member| member.cut().basis.position());
            Self::require_floor(fold_step::check_member_floor(head, target.0))?;
        }
        Ok(())
    }

    fn require_floor(check: fold_step::FloorCheck) -> io::Result<()> {
        use fold_step::FloorCheck;
        match check {
            FloorCheck::Missing => Err(io::ErrorKind::NotFound.into()),
            FloorCheck::Ahead => Err(io::ErrorKind::InvalidInput.into()),
            FloorCheck::Valid => Ok(()),
        }
    }

    fn recover(journal: Box<dyn Journal>, effects: &Effects) -> io::Result<Self> {
        let mut roster: Roster = decode(journal.root().1)?;
        journal.replay(&mut |_, bytes| {
            let next: Roster = decode(bytes)?;
            if next.roots != roster.roots { return Err(io::ErrorKind::InvalidData.into()); }
            roster = next;
            Ok(())
        })?;
        let members = roster.roots.iter().map(|(&id, key)| Ok((id, engine(id, key, effects)?))).collect::<io::Result<_>>()?;
        Ok(Self { journal, members, roster })
    }
}

/// Member keys, host metadata and evidence are one journal publication.
pub struct Linked {
    site: Site,
    writer: Writer<Family>,
}

impl Linked {
    pub fn create(
        directory: impl AsRef<std::path::Path>, scope: Id, key: [u8; 32],
        roots: BTreeMap<Id, Zeroizing<[u8; 32]>>, metadata: Vec<u8>, effects: Effects,
    ) -> io::Result<Self> {
        let site = Site { directory: directory.as_ref().to_owned(), id: scope, key: Zeroizing::new(key), effects };
        let roster = Roster { roots, metadata, evidence: BTreeMap::new() };
        let journal = crate::journal::create(&site.directory, Kind::Family, scope, &site.key, site.effects.clone(), &encode_secret(&roster)?)?;
        let family = Family::recover(journal, &site.effects)?;
        Ok(Self { site, writer: Writer::Live(family) })
    }

    pub fn open(
        directory: impl AsRef<std::path::Path>, scope: Id, key: [u8; 32], effects: Effects,
    ) -> io::Result<Self> {
        let site = Site { directory: directory.as_ref().to_owned(), id: scope, key: Zeroizing::new(key), effects };
        let family = Family::recover(site.open(Kind::Family, &mut None)?, &site.effects)?;
        Ok(Self { site, writer: Writer::Live(family) })
    }

    fn live(&mut self) -> io::Result<&mut Family> {
        let site = &self.site;
        self.writer.resume(|pending| Family::recover(site.open(Kind::Family, pending)?, &site.effects))
    }

    pub fn observe<R>(&mut self, member: Id, read: impl FnOnce(TimedCut, &[u8], &BTreeMap<(Id, u64), Arc<[u8]>>) -> R) -> io::Result<R> {
        let live = self.live()?;
        let db = live.members.get(&member).ok_or(io::ErrorKind::NotFound)?;
        let _guard = live.journal.answer_guard()?;
        Ok(read(db.cut(), &live.roster.metadata, &live.roster.evidence))
    }

    pub fn is_erase_pending(&mut self, member: Id, erase: &Id) -> io::Result<bool> {
        let live = self.live()?;
        let db = live.members.get(&member).ok_or(io::ErrorKind::NotFound)?;
        let _guard = live.journal.answer_guard()?;
        db.erase_pending(erase).map_err(io::Error::other)
    }

    pub fn publish(
        &mut self, metadata: Vec<u8>, edits: BTreeMap<(Id, u64), Option<Arc<[u8]>>>, floors: BTreeMap<Id, Version>,
    ) -> io::Result<()> {
        let live = self.live()?;
        live.check_floors(floors)?;
        let next = live.edited_roster(metadata, edits)?;
        let result = live.journal.append(&encode_secret(&next)?).and_then(|()| {
            let _guard = live.journal.answer_guard()?;
            live.roster = next;
            Ok(())
        });
        if let Err(error) = &result { self.writer = Writer::Reopen(uncertain(error)); }
        result
    }

    pub fn compact(&mut self) -> io::Result<()> {
        let live = self.live()?;
        let result = live.journal.checkpoint(live.journal.end(), &encode_secret(&live.roster)?);
        if let Err(error) = &result { self.writer = Writer::Reopen(uncertain(error)); }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_floor_requires_an_existing_member_and_a_reached_cut() {
        use fold_step::{FloorCheck, check_member_floor};

        assert!(matches!(check_member_floor(None, 0), FloorCheck::Missing));
        assert!(matches!(check_member_floor(Some(5), 6), FloorCheck::Ahead));
        assert!(matches!(check_member_floor(Some(5), 5), FloorCheck::Valid));
        assert!(matches!(check_member_floor(Some(5), 4), FloorCheck::Valid));
    }

    #[test]
    fn grouped_witnesses_count_only_advances_toward_rotation() {
        use registered_step::clock_work;
        use registered_w41_step::{needs_maintenance, since_checkpoint};
        use registered_w46_step::replay_advances;

        assert_eq!(clock_work(u64::MAX, false), Some(u64::MAX));
        assert_eq!(clock_work(u64::MAX, true), None);
        let sequence = [true, false, true].into_iter().try_fold(7, clock_work).unwrap();
        assert_eq!(sequence, 9);
        assert!(replay_advances(7, sequence, true));
        assert!(!replay_advances(7, sequence, false));
        assert!(!replay_advances(sequence, sequence, true));
        assert_eq!(since_checkpoint(7, sequence), None);
        let since = since_checkpoint(sequence, 7).unwrap();
        assert!(needs_maintenance(since, 2));
        assert!(!needs_maintenance(since, 3));
    }

    struct Projection(Vec<u8>);

    impl HostProjection for Projection {
        fn load(_: TimedCut, key: &Zeroizing<[u8; 32]>, bytes: &[u8]) -> io::Result<Self> {
            assert_eq!(**key, [3; 32]);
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
            temp.path().join("store"), [1; 16], [2; 32], opening, rtdb_effects::system::effects(),
        );
        let mut db = open(RegisteredOpening::Create { token_key: Zeroizing::new([3; 32]), metadata: b"class" })?;
        let birth = db.live()?.journal.incarnation();
        assert_ne!(birth, [0; 16]);
        let samples = [17, 18].map(|time| WitnessedLower::from_persisted_widened(Timestamp(time)));
        assert_eq!(db.witness(&samples)?, [true, true]);
        drop(db);
        let mut db = open(RegisteredOpening::Open)?;
        let live = db.live()?;
        assert_eq!(registered_w41_step::since_checkpoint(live.image.sequence, live.checkpoint), Some(2));
        db.maintain(NonZeroU64::MIN, 50, None)?;
        drop(db);
        let mut db = open(RegisteredOpening::Open)?;
        assert_eq!(db.live()?.image.sequence, 2);
        let live = db.live()?;
        assert_eq!(registered_w41_step::since_checkpoint(live.image.sequence, live.checkpoint), Some(0));
        assert_eq!(db.live()?.journal.incarnation(), birth);
        assert_eq!(db.observe(|_, p| p.0.clone())?, b"class");
        Ok(())
    }

    #[test]
    fn linked_projection_survives_compaction_and_a_rejected_member() -> io::Result<()> {
        let temp = tempfile::tempdir()?;
        let path = || temp.path().join("family");
        let root = [1; 16];
        let effects = rtdb_effects::system::effects();
        let roots = BTreeMap::from([(root, Zeroizing::new([3; 32]))]);
        let mut db = Linked::create(path(), root, [2; 32], roots, vec![], effects.clone())?;
        db.publish(vec![4], BTreeMap::new(), BTreeMap::new())?;
        assert!(db.publish(vec![5], BTreeMap::new(), BTreeMap::from([([6; 16], Version(0))])).is_err());
        assert_eq!(db.observe(root, |_, bytes, _| bytes.to_vec())?, [4]);
        db.compact()?;
        drop(db);
        let mut db = Linked::open(path(), root, [2; 32], effects)?;
        assert_eq!(*db.live()?.roster.roots[&root], [3; 32]);
        assert_eq!(db.observe(root, |_, bytes, _| bytes.to_vec())?, [4]);
        Ok(())
    }
}
