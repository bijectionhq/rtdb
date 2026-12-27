//! Opaque journals share the local decision log, using one version per journal ordinal.
use std::{fs::File, io, path::Path};

use logkeeper_contract::{Key32, MAX_APPEND_BYTES};
use rtdb_frame_evidence::{
    decision_log::{Decision, DecisionLog, ReplayLog, Settled, Tip},
    frame_header::DecisionKind,
};
use rtdb_value::coord::Version;
use crate::{NodePorts, log, own_installation, record};
use self::model::Model;
pub use self::model::{Disk, SimFile};
mod model;

const LIMIT: usize = MAX_APPEND_BYTES - record::OVERHEAD;

use rtdb_journal::{AnswerGuard, CommitError, Expectation, Held, Position, RekeyError, Settlement, Write};
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest, Sha256};

use rtdb_journal::{Journal, JournalDirectory, Kind, Replay};

use crate::{Directory, site};
use self::journal_step::{Registration, Standing};

mod journal_step;
mod journal_w34_step;

/// How the local log registers a journal of `kind`.
fn registered(kind: Kind) -> Registration {
    match kind {
        Kind::Family => Registration::Family,
        Kind::Installation => Registration::Installation,
        Kind::Attachment => Registration::Attachment,
    }
}

fn installation(registration: Registration, id: [u8; 16]) -> [u8; 16] {
    let digest = Sha256::new().chain_update(b"rtdb/local/installation/v1")
        .chain_update([journal_step::domain(registration)]).chain_update(id).finalize();
    let mut installation = [0; 16];
    installation.copy_from_slice(digest.split_at(16).0);
    installation
}

struct BoundJournal {
    log: Backend,
    interrupted: Option<Expectation>,
    installation: [u8; 16],
    // Excludes competing RTDB caches, including reads from a stale snapshot.
    // Logkeeper's own writer fencing remains independent.
    _cache: Option<File>,
}

impl JournalDirectory for Directory {
    /// Only publish after Logkeeper holds the first image. An interrupted creation restarts under the same kind.
    fn create(self, kind: Kind, id: [u8; 16], key: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>> {
        if !journal_step::image_fits(image.len(), LIMIT) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let creation = site::Claim::journal(self.path(), kind)?;
        let registration = registered(kind);
        let installation = installation(registration, id);
        let log = create_local(&creation.directory(), installation, id, key, image)?;
        let lock = creation.publish()?;
        let cache = journal_step::excludes_caches(registration).then_some(lock);
        Ok(Box::new(BoundJournal { interrupted: None, log: Backend::Local(Box::new(log)), installation, _cache: cache }))
    }

    fn open(self, kind: Kind, id: [u8; 16], key: [u8; 32]) -> io::Result<Box<dyn Journal>> {
        let registration = registered(kind);
        let (journal, cache) = site::open_journal(self.path(), kind, journal_step::excludes_caches(registration))?;
        let installation = installation(registration, id);
        let prepared = log::open(site::open_journal_log(&journal)?, id, &key, own_installation(&installation)?, NodePorts::host())?;
        let client = prepared.client().clone();
        let (log, _) = prepared.replay(&mut |_| Ok(()))?.finish()?;
        let log = log::Opened { log, client };
        Ok(Box::new(BoundJournal { interrupted: None, log: Backend::Local(Box::new(log)), installation, _cache: cache }))
    }
}

fn create_local(path: &Path, installation: [u8; 16], id: [u8; 16], key: [u8; 32], image: &[u8]) -> io::Result<log::Opened> {
    log::create(site::create_journal_log(path)?, id, &key, own_installation(&installation)?, NodePorts::host(),
        Tip::birth(Version(0)), image)
}

enum Backend {
    Local(Box<log::Opened>),
    Simulation(Model),
}

/// Deterministic installation model under the simulator's exclusive lease.
pub struct Simulated(pub Box<dyn Disk>);

impl JournalDirectory for Simulated {
    fn create(self, kind: Kind, id: [u8; 16], _: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>> {
        if !matches!(kind, Kind::Installation) { return Err(io::ErrorKind::Unsupported.into()); }
        let installation = installation(Registration::Simulation, id);
        let log = Backend::Simulation(Model::create(self.0, installation, image)?);
        Ok(Box::new(BoundJournal { interrupted: None, log, installation, _cache: None }))
    }

    fn open(self, kind: Kind, id: [u8; 16], _: [u8; 32]) -> io::Result<Box<dyn Journal>> {
        if !matches!(kind, Kind::Installation) { return Err(io::ErrorKind::Unsupported.into()); }
        let installation = installation(Registration::Simulation, id);
        let log = Backend::Simulation(Model::open(self.0, installation)?);
        Ok(Box::new(BoundJournal { interrupted: None, log, installation, _cache: None }))
    }
}

fn unclocked() -> io::Error { io::Error::new(io::ErrorKind::Unsupported, "the simulated journal keeps no clock") }

impl BoundJournal {
    fn decision_standing(&self, expected: Expectation, at: u64) -> io::Result<Standing> {
        if journal_step::is_covered(at, self.root().0) { return Ok(Standing::Retired); }
        let mut found = false;
        self.replay(&mut |ordinal, bytes| {
            if ordinal == at {
                found = <[u8; 32]>::from(Sha256::digest(bytes)) == expected.digest;
            }
            Ok(())
        })?;
        Ok(journal_step::decision_standing(found))
    }

    fn checkpoint_standing(&self, expected: Expectation, at: u64) -> Standing {
        let (through, image) = self.root();
        let same_image = journal_step::compares_image(at, through) && <[u8; 32]>::from(Sha256::digest(image)) == expected.digest;
        journal_step::checkpoint_standing(at, through, same_image)
    }
}

impl Journal for BoundJournal {
    fn incarnation(&self) -> [u8; 16] {
        match &self.log {
            Backend::Local(local) => local.log.incarnation(),
            Backend::Simulation(model) => model.incarnation,
        }
    }
    fn answer_guard(&self) -> io::Result<AnswerGuard> {
        if self.interrupted.is_some() { return Err(io::ErrorKind::Interrupted.into()); }
        match &self.log {
            Backend::Local(local) => local.log.answer_guard().map(AnswerGuard::new),
            Backend::Simulation(model) => model.disk.answer_guard().map(AnswerGuard::new),
        }
    }
    fn object_limit(&self) -> usize { LIMIT }
    fn root(&self) -> (u64, &[u8]) {
        match &self.log {
            Backend::Local(local) => {
                let (tip, image) = local.log.root();
                (tip.sequence, image)
            }
            Backend::Simulation(model) => (model.through, &model.image),
        }
    }

    fn end(&self) -> u64 {
        match &self.log {
            Backend::Local(local) => local.log.tip().sequence,
            Backend::Simulation(model) => model.end(),
        }
    }

    fn commit(&mut self, write: Write<'_>) -> Result<Held, CommitError> {
        if self.interrupted.is_some() { return Err(CommitError::Refused(io::ErrorKind::Interrupted.into())); }
        let valid = match write.position {
            Position::Decision(at) => journal_step::follows(self.end(), at),
            Position::Checkpoint(at) => self.end() == at,
        };
        if !valid || !journal_step::image_fits(write.bytes.len(), LIMIT) {
            return Err(CommitError::Refused(io::ErrorKind::InvalidInput.into()));
        }
        let digest = Sha256::digest(write.bytes).into();
        let expected = Expectation {
            installation: self.installation, incarnation: self.incarnation(),
            position: write.position, digest,
        };
        let result = match &mut self.log {
            Backend::Simulation(model) => model.publish(write),
            Backend::Local(local) => match write.position {
                Position::Decision(at) => {
                    let decision = Decision::new(local.log.tip(), DecisionKind::Submit, Version(at), write.bytes)
                        .ok_or_else(|| CommitError::Refused(io::ErrorKind::InvalidInput.into()))?;
                    local.log.append(decision).map_err(|why| CommitError::Refused(io::Error::other(why)))?;
                    match local.log.barrier() {
                        Settled::Held(tip) if tip.sequence == at => Ok(()),
                        Settled::Held(_) => Err(io::ErrorKind::InvalidData.into()),
                        Settled::Refused(why) => return Err(CommitError::Refused(io::Error::other(why))),
                        Settled::Unknown(_) | Settled::DeclaredLoss(_) => Err(io::ErrorKind::Interrupted.into()),
                    }
                }
                Position::Checkpoint(_) => local.log.checkpoint(write.bytes),
            },
        };
        match result {
            Ok(()) => Ok(Held(expected)),
            Err(error) => {
                self.interrupted = Some(expected);
                Err(CommitError::Unknown(expected, error))
            }
        }
    }

    fn settle(&self, expected: Expectation) -> io::Result<Settlement> {
        let same_incarnation = expected.incarnation == self.incarnation();
        if !journal_step::names_store(expected.installation == self.installation, same_incarnation) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let _guard = self.answer_guard()?;
        let standing = match expected.position {
            Position::Decision(at) => self.decision_standing(expected, at)?,
            Position::Checkpoint(at) => self.checkpoint_standing(expected, at),
        };
        Ok(match standing {
            Standing::Retired => Settlement::Retired,
            Standing::Held => Settlement::Held(Held(expected)),
            Standing::Excluded => Settlement::Excluded,
        })
    }

    fn clock(&self) -> io::Result<Timestamp> {
        match &self.log {
            Backend::Local(log) => Ok(log.client.clock()?.now),
            Backend::Simulation(_) => Err(unclocked()),
        }
    }

    fn withheld_clock(&self) -> io::Result<Option<Timestamp>> {
        match &self.log {
            Backend::Local(log) => Ok(log.client.clock()?.withheld),
            Backend::Simulation(_) => Err(unclocked()),
        }
    }

    fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> {
        match &self.log {
            Backend::Local(log) => log.client.confirm_clock(about),
            Backend::Simulation(_) => Err(unclocked()),
        }
    }

    fn rekey(&mut self, key: [u8; 32]) -> Result<(), RekeyError> {
        let _guard = self.answer_guard().map_err(RekeyError::Refused)?;
        match &mut self.log {
            Backend::Local(local) => local.client.run(move |log| async move { log.rekey(Key32::new(key)).await })
                .map_err(RekeyError::Unknown)?
                .map(|_| ())
                .map_err(|error| RekeyError::Unknown(io::Error::other(error))),
            Backend::Simulation(_) => {
                Err(RekeyError::Refused(io::Error::new(io::ErrorKind::Unsupported, "the simulated journal has no key")))
            }
        }
    }

    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()> {
        let mut previous = self.root().0;
        let mut deliver = |ordinal, bytes: &[u8]| -> io::Result<()> {
            if !journal_step::follows(previous, ordinal) { return Err(io::ErrorKind::InvalidData.into()); }
            apply(ordinal, bytes)?;
            previous = ordinal;
            Ok(())
        };
        match &self.log {
            Backend::Local(local) => local.log.replay(&mut |decision| deliver(decision.next().sequence, decision.body()))?,
            Backend::Simulation(model) => model.replay(&mut deliver)?,
        }
        if !journal_w34_step::replays_whole(previous, self.end()) { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, io, path::Path, sync::{Arc, Mutex}};

    use super::{Disk, JournalDirectory, create_local, SimFile, Simulated, installation, registered};
    use crate::{Directory, site};
    use rtdb_journal::{CommitError, Held, Kind, Position, RekeyError, Settlement, Write};
    use rtdb_value::timestamp::Timestamp;

    #[derive(Default)]
    struct Files {
        root: Vec<u8>,
        tail: Vec<u8>,
        lose_reply: bool,
    }

    #[derive(Clone, Default)]
    struct Medium(Arc<Mutex<Files>>);

    impl Medium {
        fn write(&self, apply: impl FnOnce(&mut Files)) -> io::Result<()> {
            let mut files = self.0.lock().unwrap();
            apply(&mut files);
            if std::mem::take(&mut files.lose_reply) { return Err(io::ErrorKind::Interrupted.into()); }
            Ok(())
        }
    }

    impl Disk for Medium {
        fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>> { Ok(self.0.clone()) }
        fn draw_incarnation(&self) -> io::Result<[u8; 16]> { Ok([7; 16]) }
        fn sync_directory(&self) -> io::Result<()> { Ok(()) }
        fn read(&self, file: SimFile) -> io::Result<Vec<u8>> {
            let files = self.0.lock().unwrap();
            Ok(match file { SimFile::Root => files.root.clone(), SimFile::Tail => files.tail.clone() })
        }
        fn replace(&self, file: SimFile, bytes: &[u8]) -> io::Result<()> {
            self.write(|files| match file {
                SimFile::Root => files.root = bytes.to_vec(),
                SimFile::Tail => files.tail = bytes.to_vec(),
            })
        }
        fn append_synced(&self, bytes: &[u8]) -> io::Result<()> {
            self.write(|files| files.tail.extend_from_slice(bytes))
        }
    }

    const ID: [u8; 16] = [1; 16];
    const KEY: [u8; 32] = [2; 32];

    fn create(path: &Path, kind: Kind, image: &[u8]) -> io::Result<Box<dyn super::Journal>> {
        JournalDirectory::create(Directory::new(path), kind, ID, KEY, image)
    }

    fn open(path: &Path, kind: Kind) -> io::Result<Box<dyn super::Journal>> {
        JournalDirectory::open(Directory::new(path), kind, ID, KEY)
    }

    #[test]
    fn an_interrupted_creation_does_not_open_and_starts_again() {
        // What is on the disk after a crash at each step of a creation.
        let interruptions: [fn(&Path, Kind); 5] = [
            |path, _| fs::create_dir(path).unwrap(),
            |path, kind| drop(site::Claim::journal(path, kind).unwrap()),
            |path, kind| fs::create_dir(site::Claim::journal(path, kind).unwrap().directory()).unwrap(),
            |path, kind| {
                let claim = site::Claim::journal(path, kind).unwrap();
                drop(site::create(&claim.directory()).unwrap());
            },
            |path, kind| {
                let claim = site::Claim::journal(path, kind).unwrap();
                drop(create_local(&claim.directory(), installation(registered(kind), ID), ID, KEY, b"interrupted").unwrap());
            },
        ];
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            for (step, interrupt) in interruptions.iter().enumerate() {
                let parent = tempfile::tempdir().unwrap();
                let path = parent.path().join("journal");
                interrupt(&path, kind);
                assert!(!Directory::new(&path).present().unwrap(), "step {step}");
                assert_eq!(open(&path, kind).err().unwrap().kind(), io::ErrorKind::NotFound, "step {step}");

                let mut journal = create(&path, kind, b"birth").unwrap();
                assert!(Directory::new(&path).present().unwrap(), "step {step}");
                assert_eq!((journal.root(), journal.end()), ((0, b"birth".as_slice()), 0), "step {step}");
                journal.append(b"first").unwrap();
                drop(journal);
                assert_eq!(create(&path, kind, b"again").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
                let reopened = open(&path, kind).unwrap();
                assert_eq!((reopened.root(), reopened.end()), ((0, b"birth".as_slice()), 1), "step {step}");
            }
        }
    }

    #[test]
    fn a_creation_removes_nothing_of_another_that_is_under_way() {
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            let parent = tempfile::tempdir().unwrap();
            let path = parent.path().join("journal");
            let first = site::Claim::journal(&path, kind).unwrap();
            fs::create_dir(first.directory()).unwrap();
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::WouldBlock);
            assert_eq!(site::create(&path).err().unwrap().kind(), io::ErrorKind::ResourceBusy);
            assert!(first.directory().is_dir());
            drop(first);
            assert_eq!(site::create(&path).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(create(&path, kind, b"second").unwrap().root(), (0, b"second".as_slice()));
        }
    }

    #[test]
    fn a_standalone_creation_cannot_be_taken_over_by_a_journal() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let first = site::create(&path)?;
        first.files.put("survivor", b"first")?;
        let kinds = [Kind::Family, Kind::Installation, Kind::Attachment];
        for kind in kinds {
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::WouldBlock);
        }
        drop(first);
        for kind in kinds {
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        }
        assert_eq!(fs::read(path.join(site::IMAGES).join("survivor"))?, b"first");
        let restarted = site::create(&path)?;
        assert!(restarted.files.names()?.is_empty());
        fs::create_dir(path.join("log"))?;
        restarted.created()?;
        drop(restarted);
        for kind in kinds {
            assert_eq!(open(&path, kind).err().unwrap().kind(), io::ErrorKind::InvalidData);
        }
        Ok(())
    }

    #[test]
    fn a_published_journal_cannot_restart_without_its_directory() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        drop(create(&path, Kind::Attachment, b"birth")?);
        fs::remove_dir_all(path.join(site::JOURNAL))?;
        assert!(Directory::new(&path).present()?);
        assert_eq!(open(&path, Kind::Attachment).err().unwrap().kind(), io::ErrorKind::NotFound);
        assert_eq!(create(&path, Kind::Attachment, b"again").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert!(!path.join(site::JOURNAL).try_exists()?);
        Ok(())
    }

    #[test]
    fn interrupted_and_published_journals_belong_to_one_kind() -> io::Result<()> {
        for (kind, other) in [
            (Kind::Attachment, Kind::Family),
            (Kind::Family, Kind::Installation),
            (Kind::Installation, Kind::Attachment),
        ] {
            let parent = tempfile::tempdir()?;
            let path = parent.path().join("journal");
            let claim = site::Claim::journal(&path, kind)?;
            fs::create_dir(claim.directory())?;
            let previous = claim.directory().join("survivor");
            fs::write(&previous, b"first")?;
            drop(claim);
            assert_eq!(create(&path, other, b"foreign").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(fs::read(&previous)?, b"first");
            drop(create(&path, kind, b"second")?);
            assert!(!previous.try_exists()?);
            assert_eq!(open(&path, other).err().unwrap().kind(), io::ErrorKind::InvalidData);
            assert_eq!(site::open(&path).err().unwrap().kind(), io::ErrorKind::InvalidData);
            assert_eq!(open(&path, kind)?.root(), (0, b"second".as_slice()));
        }
        Ok(())
    }

    #[test]
    fn a_family_takeover_waits_for_delivery_then_fences_the_old_opening() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("family");
        let mut first = create(&path, Kind::Family, b"initial")?;
        first.append(b"held")?;
        let guard = first.answer_guard()?;
        assert!(open(&path, Kind::Family).is_err());
        drop(guard);
        let mut next = open(&path, Kind::Family)?;
        assert_eq!(next.end(), 1);
        assert!(first.answer_guard().is_err());
        assert!(first.append(b"stale").is_err());
        next.append(b"next")?;
        assert_eq!(next.end(), 2);
        Ok(())
    }

    #[test]
    fn reopening_a_journal_selects_the_latest_checkpoint_and_its_tail() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        let mut log = create(&path, Kind::Attachment, b"birth")?;
        for at in 1..=3 {
            log.append(b"covered")?;
            log.checkpoint(at, &at.to_be_bytes())?;
        }
        log.append(b"tail")?;
        drop(log);
        let log = open(&path, Kind::Attachment)?;
        assert_eq!(log.root(), (3, 3_u64.to_be_bytes().as_slice()));
        let mut replayed = Vec::new();
        log.replay(&mut |at, bytes| { replayed.push((at, bytes.to_vec())); Ok(()) })?;
        assert_eq!(replayed, [(4, b"tail".to_vec())]);
        Ok(())
    }

    #[test]
    fn a_rekeyed_journal_opens_under_the_new_key_alone() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        let mut journal = create(&path, Kind::Attachment, b"birth")?;
        journal.append(b"first")?;
        let next = [3; 32];
        journal.rekey(next).map_err(io::Error::other)?;
        journal.append(b"second")?;
        drop(journal);
        assert!(open(&path, Kind::Attachment).is_err());
        let journal = JournalDirectory::open(Directory::new(&path), Kind::Attachment, ID, next)?;
        let mut held = Vec::new();
        journal.replay(&mut |_, bytes| { held.push(bytes.to_vec()); Ok(()) })?;
        assert_eq!((journal.root(), held), ((0, b"birth".as_slice()), vec![b"first".to_vec(), b"second".to_vec()]));
        Ok(())
    }

    #[test]
    fn a_journal_confirms_only_a_time_near_the_clock_of_its_host() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let journal = create(&parent.path().join("journal"), Kind::Attachment, b"birth")?;
        let now = journal.clock()?;
        assert_eq!(journal.withheld_clock()?, None);
        assert!(journal.confirm_clock(now)?);
        assert!(!journal.confirm_clock(Timestamp(now.0 + 3_600_000_000))?);
        assert!(journal.clock()? >= now);
        Ok(())
    }

    #[test]
    fn a_simulated_journal_states_that_it_has_neither_clock_nor_key() -> io::Result<()> {
        let mut journal = Simulated(Box::new(Medium::default())).create(Kind::Installation, [1; 16], [2; 32], b"birth")?;
        let unsupported = io::ErrorKind::Unsupported;
        assert_eq!(journal.clock().unwrap_err().kind(), unsupported);
        assert_eq!(journal.withheld_clock().unwrap_err().kind(), unsupported);
        assert_eq!(journal.confirm_clock(Timestamp(0)).unwrap_err().kind(), unsupported);
        assert!(matches!(journal.rekey([3; 32]), Err(RekeyError::Refused(error)) if error.kind() == unsupported));
        Ok(())
    }

    #[test]
    fn only_the_interrupted_publication_carries_a_settlement_expectation() -> io::Result<()> {
        for position in [Position::Decision(1), Position::Checkpoint(0)] {
            let disk = Medium::default();
            let directory = || Simulated(Box::new(disk.clone()));
            let mut journal = directory().create(Kind::Installation, [1; 16], [2; 32], b"birth")?;
            disk.0.lock().unwrap().lose_reply = true;
            let write = Write { position, bytes: b"first" };
            let Err(CommitError::Unknown(expected, _)) = journal.commit(write) else {
                return Err(io::ErrorKind::InvalidData.into());
            };
            assert_eq!(expected.position, position);
            assert_eq!(expected.incarnation, [7; 16]);
            assert!(matches!(journal.commit(Write { position, bytes: b"later" }), Err(CommitError::Refused(_))));
            drop(journal);
            let recovered = directory().open(Kind::Installation, [1; 16], [2; 32])?;
            assert_eq!(recovered.settle(expected)?, Settlement::Held(Held(expected)));
        }
        Ok(())
    }
}
