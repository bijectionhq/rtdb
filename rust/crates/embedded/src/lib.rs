//! Binding between a single cached RTDB writer and a local Logkeeper installation.
use std::{fs::{DirBuilder, File, OpenOptions}, io, path::{Path, PathBuf}};

use logkeeper_local::Journal as LocalLog;
use sha2::{Digest, Sha256};

use rtdb_effects::journal::{Journal, JournalDirectory, Kind, Replay};

pub struct Directory(PathBuf);

impl Directory {
    pub fn new(path: impl AsRef<Path>) -> Self { Self(path.as_ref().to_owned()) }
}

fn installation(kind: Kind, id: [u8; 16]) -> [u8; 16] {
    let domain = match kind { Kind::Database => 1u8, Kind::Family => 2 };
    let digest = Sha256::new().chain_update(b"rtdb/local/installation/v1")
        .chain_update([domain]).chain_update(id).finalize();
    let mut installation = [0; 16];
    installation.copy_from_slice(digest.split_at(16).0);
    installation
}

struct BoundJournal {
    log: LocalLog,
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
        let cache = if matches!(kind, Kind::Database) {
            let file = options.read(true).write(true).create_new(true).open(path.join("cache.lock"))?;
            file.try_lock().map_err(io::Error::from)?;
            Some(file)
        } else { None };
        logkeeper_durable::sync_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?, logkeeper_durable::SyncPolicy::Full)?;
        let installation = installation(kind, id);
        let mut log = LocalLog::create(path.join("keeper"), installation, id, key)?;
        log.checkpoint(0, image)?;
        Ok(Box::new(BoundJournal { log, installation, _cache: cache }))
    }

    fn open(self, kind: Kind, id: [u8; 16], key: [u8; 32]) -> io::Result<Box<dyn Journal>> {
        let path = self.0.as_path();
        let path = path.canonicalize()?;
        let cache = if matches!(kind, Kind::Database) {
            let file = OpenOptions::new().read(true).write(true).open(path.join("cache.lock"))?;
            file.try_lock().map_err(io::Error::from)?;
            Some(file)
        } else { None };
        let installation = installation(kind, id);
        let log = LocalLog::open(path.join("keeper"), installation, id, key)?;
        Ok(Box::new(BoundJournal { log, installation, _cache: cache }))
    }

}

impl Journal for BoundJournal {
    fn ensure_current(&self) -> io::Result<()> { self.log.ensure_current() }
    fn root(&self) -> (u64, &[u8]) { self.log.root() }
    fn end(&self) -> u64 { self.log.end() }

    fn append(&mut self, body: &[u8]) -> io::Result<()> {
        let next = self.end().checked_add(1).ok_or(io::ErrorKind::InvalidData)?;
        let operation = Sha256::new().chain_update(b"rtdb/local/decision/v1")
            .chain_update(self.installation).chain_update(next.to_be_bytes()).chain_update(body).finalize();
        if self.log.append(operation.into(), body)? != next || self.end() != next {
            return Err(io::Error::other("keeper returned a different decision ordinal"));
        }
        Ok(())
    }

    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()> {
        let mut previous = self.root().0;
        self.log.replay(|ordinal, bytes| {
            if previous.checked_add(1) != Some(ordinal) { return Err(io::ErrorKind::InvalidData.into()); }
            apply(ordinal, bytes)?;
            previous = ordinal;
            Ok(())
        })?;
        if previous != self.end() { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }

    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()> {
        self.log.checkpoint(self.log.end(), image)
    }
}
