//! The opaque journal of a family or of a registered installation, over Logkeeper's local journal.
//! A standalone database keeps typed decisions instead, see [`crate::Directory`] and `log`.
use std::{fs::{File, OpenOptions}, io, path::Path};

use logkeeper_durable::{SyncPolicy, sync_directory};
use logkeeper_local::{Journal as LocalLog, PublicationError, simulation};
pub use logkeeper_local::simulation::{Disk, File as SimFile};
use rtdb_effects::journal::{AnswerGuard, CommitError, Expectation, Held, Position, Settlement, Write};
use sha2::{Digest, Sha256};

use rtdb_effects::journal::{Journal, JournalDirectory, Kind, Replay};

use crate::{Directory, site};
use self::journal_step::{Registration, Standing};

mod journal_step;
mod journal_w34_step;

/// Where Logkeeper keeps the journal inside its directory.
const KEEPER: &str = "keeper";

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
    installation: [u8; 16],
    // Excludes competing RTDB caches, including reads from a stale snapshot.
    // Logkeeper's own writer fencing remains independent.
    _cache: Option<File>,
}

/// Takes the lock of the journal in `path`, or says at once that another opening or creation has it.
fn lock_cache(path: &Path, options: &OpenOptions) -> io::Result<File> {
    let file = options.open(path.join(site::CACHE_LOCK))?;
    file.try_lock().map_err(io::Error::from)?;
    Ok(file)
}

impl JournalDirectory for Directory {
    /// The journal exists once its first image is held. A creation that ended before that is started again by the next one.
    fn create(self, kind: Kind, id: [u8; 16], key: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>> {
        if !journal_step::image_fits(image.len(), logkeeper_local::MAX_LOCAL_BYTES) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let path = site::claim(self.path())?;
        // A family takes the lock too, until it exists: a second creation would remove what the first one is writing.
        let creation = lock_cache(&path, &site::private_file())?;
        site::begin(&path, &[KEEPER])?;
        let registration = registered(kind);
        let installation = installation(registration, id);
        let mut log = LocalLog::create(path.join(KEEPER), installation, id, key)?;
        log.checkpoint(0, image).map_err(io::Error::other)?;
        site::finish(&path)?;
        let cache = journal_step::excludes_caches(registration).then_some(creation);
        Ok(Box::new(BoundJournal { log: Backend::Local(Box::new(log)), installation, _cache: cache }))
    }

    fn open(self, kind: Kind, id: [u8; 16], key: [u8; 32]) -> io::Result<Box<dyn Journal>> {
        let path = self.path().canonicalize()?;
        // A journal that is complete stays so, and no creation touches it any more.
        if !site::present(&path)? { return Err(io::ErrorKind::NotFound.into()); }
        let registration = registered(kind);
        let cache = if journal_step::excludes_caches(registration) {
            Some(lock_cache(&path, OpenOptions::new().read(true).write(true))?)
        } else { None };
        // The creation can have ended between the removal of its marker and the sync. The marker must not return after this.
        sync_directory(&path, SyncPolicy::Full)?;
        let installation = installation(registration, id);
        let log = LocalLog::open(path.join(KEEPER), installation, id, key)?;
        Ok(Box::new(BoundJournal { log: Backend::Local(Box::new(log)), installation, _cache: cache }))
    }

}

enum Backend {
    Local(Box<LocalLog>),
    Simulation(simulation::Journal),
}

macro_rules! journal {
    ($owner:expr, $method:ident($($arg:expr),*)) => {
        match $owner {
            Backend::Local(log) => log.$method($($arg),*),
            Backend::Simulation(log) => log.$method($($arg),*),
        }
    };
}

/// Deterministic installation model under the simulator's exclusive lease.
pub struct Simulated(pub Box<dyn Disk>);

impl JournalDirectory for Simulated {
    fn create(self, kind: Kind, id: [u8; 16], _: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>> {
        if !matches!(kind, Kind::Installation) { return Err(io::ErrorKind::Unsupported.into()); }
        let installation = installation(Registration::Simulation, id);
        let log = Backend::Simulation(simulation::Journal::create(self.0, installation, image)?);
        Ok(Box::new(BoundJournal { log, installation, _cache: None }))
    }

    fn open(self, kind: Kind, id: [u8; 16], _: [u8; 32]) -> io::Result<Box<dyn Journal>> {
        if !matches!(kind, Kind::Installation) { return Err(io::ErrorKind::Unsupported.into()); }
        let installation = installation(Registration::Simulation, id);
        let log = Backend::Simulation(simulation::Journal::open(self.0, installation)?);
        Ok(Box::new(BoundJournal { log, installation, _cache: None }))
    }
}

fn operation(expected: Expectation, ordinal: u64) -> [u8; 32] {
    Sha256::new().chain_update(b"rtdb/local/decision/v3")
        .chain_update(expected.installation).chain_update(expected.incarnation)
        .chain_update(ordinal.to_be_bytes()).chain_update(expected.digest).finalize().into()
}

impl BoundJournal {
    fn decision_standing(&self, expected: Expectation, at: u64) -> io::Result<Standing> {
        if journal_step::is_covered(at, self.root().0) { return Ok(Standing::Retired); }
        let identity = operation(expected, at);
        Ok(journal_step::decision_standing(journal!(&self.log, receipt(at))? == Some((identity, expected.digest))))
    }

    fn checkpoint_standing(&self, expected: Expectation, at: u64) -> Standing {
        let (through, image) = self.root();
        let same_image = journal_step::compares_image(at, through) && <[u8; 32]>::from(Sha256::digest(image)) == expected.digest;
        journal_step::checkpoint_standing(at, through, same_image)
    }
}

impl Journal for BoundJournal {
    fn incarnation(&self) -> [u8; 16] { journal!(&self.log, incarnation()) }
    fn answer_guard(&self) -> io::Result<AnswerGuard> {
        match &self.log {
            Backend::Local(log) => log.answer_guard().map(AnswerGuard::new),
            Backend::Simulation(log) => log.answer_guard().map(AnswerGuard::new),
        }
    }
    fn object_limit(&self) -> usize { logkeeper_local::MAX_LOCAL_BYTES }
    fn root(&self) -> (u64, &[u8]) { journal!(&self.log, root()) }
    fn end(&self) -> u64 { journal!(&self.log, end()) }

    fn commit(&mut self, write: Write<'_>) -> Result<Held, CommitError> {
        let digest = Sha256::digest(write.bytes).into();
        let expected = Expectation {
            installation: self.installation, incarnation: journal!(&self.log, incarnation()),
            position: write.position, digest,
        };
        let result = match write.position {
            Position::Decision(at) => {
                let identity = operation(expected, at);
                journal!(&mut self.log, append(at, identity, write.bytes)).map(Position::Decision)
            }
            Position::Checkpoint(through) => {
                journal!(&mut self.log, checkpoint(through, write.bytes)).map(|()| write.position)
            }
        };
        match result {
            Ok(held) if held == write.position => Ok(Held(expected)),
            Ok(_) => Err(CommitError::Unknown(expected, io::ErrorKind::InvalidData.into())),
            Err(PublicationError::Unknown(error)) => Err(CommitError::Unknown(expected, error)),
            Err(PublicationError::Refused(error)) => Err(CommitError::Refused(error)),
        }
    }

    fn settle(&self, expected: Expectation) -> io::Result<Settlement> {
        let same_incarnation = expected.incarnation == journal!(&self.log, incarnation());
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

    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()> {
        let mut previous = self.root().0;
        journal!(&self.log, replay(|ordinal, bytes: &[u8]| {
            if !journal_step::follows(previous, ordinal) { return Err(io::ErrorKind::InvalidData.into()); }
            apply(ordinal, bytes)?;
            previous = ordinal;
            Ok(())
        }))?;
        if !journal_w34_step::replays_whole(previous, self.end()) { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }
}

#[cfg(feature = "test-support")]
impl Directory {
    /// Interrupt an unpublished keeper object. The simulation owns the
    /// installation exclusively and supplies an already protected body.
    /// No held object, register or acknowledged ordinal is edited.
    pub fn tear_staged_write(&self, protected: &[u8], offset: u64) -> io::Result<u64> {
        logkeeper_local::test_support::tear_staged_write(&self.path().join(KEEPER), protected, offset)
    }

    pub fn staged_write_exists(&self) -> io::Result<bool> {
        logkeeper_local::test_support::staged_write_exists(&self.path().join(KEEPER))
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, io, path::Path, sync::{Arc, Mutex}};

    use super::{Disk, JournalDirectory, KEEPER, SimFile, Simulated, lock_cache};
    use crate::{Directory, site};
    use rtdb_effects::journal::{CommitError, Held, Kind, Position, Settlement, Write};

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
            |path, _| {
                fs::create_dir(path).unwrap();
                fs::write(path.join(site::CACHE_LOCK), b"").unwrap();
            },
            |path, _| {
                fs::create_dir(path).unwrap();
                fs::write(path.join(site::CACHE_LOCK), b"").unwrap();
                fs::write(path.join(site::CREATING), b"").unwrap();
            },
            |path, _| {
                fs::create_dir_all(path.join(KEEPER).join("keys-primary")).unwrap();
                fs::write(path.join(KEEPER).join("lock"), b"").unwrap();
                fs::write(path.join(site::CACHE_LOCK), b"").unwrap();
                fs::write(path.join(site::CREATING), b"").unwrap();
            },
            |path, kind| {
                drop(create(path, kind, b"interrupted").unwrap());
                fs::write(path.join(site::CREATING), b"").unwrap();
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
            let path = site::claim(&parent.path().join("journal")).unwrap();
            let first = lock_cache(&path, &site::private_file()).unwrap();
            site::begin(&path, &[KEEPER]).unwrap();
            fs::create_dir(path.join(KEEPER)).unwrap();
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::WouldBlock);
            assert!(path.join(KEEPER).is_dir());
            drop(first);
            assert_eq!(create(&path, kind, b"second").unwrap().root(), (0, b"second".as_slice()));
        }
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
