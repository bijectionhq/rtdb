//! Binding between a single cached RTDB writer and a local Logkeeper installation.
use std::{fs::{DirBuilder, File, OpenOptions}, io, path::{Path, PathBuf}};

use logkeeper_local::{Journal as LocalLog, simulation};
pub use logkeeper_local::simulation::{Disk, File as SimFile};
use rtdb_effects::journal::{AnswerGuard, CommitError, Expectation, Held, Position, Settlement, Write};
use sha2::{Digest, Sha256};

pub use rtdb_effects::journal::JournalDirectory;
use rtdb_effects::journal::{Journal, Kind, Replay};

pub struct Directory(PathBuf);

impl Directory {
    pub fn new(path: impl AsRef<Path>) -> Self { Self(path.as_ref().to_owned()) }
}

enum Registration { Local(Kind), Simulation }

fn installation(registration: Registration, id: [u8; 16]) -> [u8; 16] {
    let domain = match registration {
        Registration::Local(Kind::Database) => 1u8,
        Registration::Local(Kind::Family) => 2,
        Registration::Local(Kind::Installation) => 3,
        Registration::Local(Kind::Attachment) => 4,
        Registration::Simulation => 5,
    };
    let digest = Sha256::new().chain_update(b"rtdb/local/installation/v1")
        .chain_update([domain]).chain_update(id).finalize();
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

impl JournalDirectory for Directory {
    fn create(self, kind: Kind, id: [u8; 16], key: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>> {
        let path = self.0.as_path();
        let mut builder = DirBuilder::new();
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
            builder.mode(0o700);
            options.mode(0o600);
        }
        builder.create(path)?;
        let path = path.canonicalize()?;
        let cache = if matches!(kind, Kind::Database | Kind::Installation | Kind::Attachment) {
            let file = options.read(true).write(true).create_new(true).open(path.join("cache.lock"))?;
            file.try_lock().map_err(io::Error::from)?;
            Some(file)
        } else { None };
        logkeeper_durable::sync_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?, logkeeper_durable::SyncPolicy::Full)?;
        let installation = installation(Registration::Local(kind), id);
        let mut log = LocalLog::create(path.join("keeper"), installation, id, key)?;
        log.checkpoint(0, image)?;
        Ok(Box::new(BoundJournal { log: Backend::Local(Box::new(log)), installation, _cache: cache }))
    }

    fn open(self, kind: Kind, id: [u8; 16], key: [u8; 32]) -> io::Result<Box<dyn Journal>> {
        let path = self.0.as_path();
        let path = path.canonicalize()?;
        let cache = if matches!(kind, Kind::Database | Kind::Installation | Kind::Attachment) {
            let file = OpenOptions::new().read(true).write(true).open(path.join("cache.lock"))?;
            file.try_lock().map_err(io::Error::from)?;
            Some(file)
        } else { None };
        let installation = installation(Registration::Local(kind), id);
        let log = LocalLog::open(path.join("keeper"), installation, id, key)?;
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

impl Journal for BoundJournal {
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
                journal!(&mut self.log, append(at, identity, write.bytes)).and_then(|held| {
                    if held == at { Ok(()) } else { Err(io::ErrorKind::InvalidData.into()) }
                })
            }
            Position::Checkpoint(through) => journal!(&mut self.log, checkpoint(through, write.bytes)),
        };
        match result {
            Ok(()) => Ok(Held(expected)),
            Err(error) if journal!(&self.log, uncertain()) => Err(CommitError::Unknown(expected, error)),
            Err(error) => Err(CommitError::Refused(error)),
        }
    }

    fn settle(&self, expected: Expectation) -> io::Result<Settlement> {
        if expected.installation != self.installation || expected.incarnation != journal!(&self.log, incarnation()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let _guard = self.answer_guard()?;
        let (through, image) = self.root();
        let held = match expected.position {
            Position::Decision(at) => {
                if at <= through { return Ok(Settlement::Retired); }
                let identity = operation(expected, at);
                journal!(&self.log, receipt(at))? == Some((identity, expected.digest))
            }
            Position::Checkpoint(at) => {
                if at < through { return Ok(Settlement::Retired); }
                if at == through && <[u8; 32]>::from(Sha256::digest(image)) != expected.digest {
                    // Another checkpoint may have covered the same prefix.
                    return Ok(Settlement::Retired);
                }
                at == through
            }
        };
        Ok(if held { Settlement::Held(Held(expected)) } else { Settlement::Excluded })
    }

    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()> {
        let mut previous = self.root().0;
        journal!(&self.log, replay(|ordinal, bytes: &[u8]| {
            if previous.checked_add(1) != Some(ordinal) { return Err(io::ErrorKind::InvalidData.into()); }
            apply(ordinal, bytes)?;
            previous = ordinal;
            Ok(())
        }))?;
        if previous != self.end() { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }
}

#[cfg(feature = "test-support")]
impl Directory {
    /// Interrupt an unpublished keeper object. The simulation owns the
    /// installation exclusively and supplies an already protected body.
    /// No held object, register or acknowledged ordinal is edited.
    pub fn tear_staged_write(&self, protected: &[u8], offset: u64) -> io::Result<u64> {
        use io::Write as _;
        if protected.len() < 2 { return Err(io::ErrorKind::InvalidInput.into()); }
        let size = 1 + offset % (protected.len() as u64 - 1);
        let path = self.0.join("keeper/staged");
        let mut file = File::create_new(&path)?;
        file.write_all(protected.split_at(size as usize).0)?;
        file.sync_all()?;
        logkeeper_durable::sync_entry(&path, logkeeper_durable::SyncPolicy::Full)?;
        Ok(size)
    }

    pub fn staged_write_exists(&self) -> io::Result<bool> {
        self.0.join("keeper/staged").try_exists()
    }
}
