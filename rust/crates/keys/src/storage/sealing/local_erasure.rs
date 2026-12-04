use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
};

use fs2::FileExt;
use uuid::Uuid;

use crate::storage::{AppleSync, sync_directory, sync_file};
use rtdb_types::store::{Error, Result};

/// Durable admission and drain under the original Classic object vault.
pub struct LocalErasureCustody {
    scope: PathBuf,
    apple_sync: AppleSync,
}

impl LocalErasureCustody {
    pub fn admit(&self, database: Uuid, generation: u64) -> Result<File> {
        let _gate = self.gate()?;
        self.require_database(database, generation)?;
        let name = generation_name(generation, "admission");
        if read(&self.scope.join(name), 0)?.is_some() {
            return Err(Error::Closed("The original Local generation is closed".into()));
        }
        let path = self.scope.join(generation_name(generation, "readers"));
        let file = lock_file(&path)?;
        FileExt::lock_shared(&file).map_err(io(&path))?;
        Ok(file)
    }

    pub fn seal_admission(&self, database: Uuid, generation: u64) -> Result<()> {
        let _gate = self.gate()?;
        self.require_database(database, generation)?;
        persist(&self.scope, &generation_name(generation, "admission"), &[], self.apple_sync)
    }

    pub fn bind_cut(&self, database: Uuid, generation: u64, commitment: [u8; 32]) -> Result<()> {
        let _gate = self.gate()?;
        self.require_database(database, generation)?;
        if read(&self.scope.join(generation_name(generation, "admission")), 0)?.is_none() { return Err(invalid()); }
        persist(&self.scope, &generation_name(generation, "closed"), &commitment, self.apple_sync)
    }

    /// Records the drain while holding exclusive custody of the closed generation.
    pub fn finish_drain(&self, database: Uuid, generation: u64, commitment: [u8; 32]) -> Result<bool> {
        let _gate = self.gate()?;
        self.require_database(database, generation)?;
        if !matches_commitment(&self.scope, generation, "closed", commitment)? { return Err(invalid()); }
        let path = self.scope.join(generation_name(generation, "readers"));
        let file = lock_file(&path)?;
        match FileExt::try_lock_exclusive(&file) {
            Ok(()) => {
                persist(&self.scope, &generation_name(generation, "drained"), &commitment, self.apple_sync)?;
                Ok(true)
            }
            Err(error) if error.kind() == fs2::lock_contended_error().kind() => Ok(false),
            Err(error) => Err(io(&path)(error)),
        }
    }

    pub fn verifies_drain(&self, database: Uuid, generation: u64, commitment: [u8; 32]) -> Result<bool> {
        let _gate = self.gate()?;
        self.require_database(database, generation)?;
        Ok(read(&self.scope.join(generation_name(generation, "admission")), 0)?.is_some()
            && matches_commitment(&self.scope, generation, "closed", commitment)?
            && matches_commitment(&self.scope, generation, "drained", commitment)?)
    }

    pub fn had_drain(&self, database: Uuid, generation: u64) -> Result<bool> {
        let _gate = self.gate()?;
        self.require_database(database, generation)?;
        let Some(commitment) = read(&self.scope.join(generation_name(generation, "drained")), 32)? else { return Ok(false); };
        Ok(read(&self.scope.join(generation_name(generation, "admission")), 0)?.is_some()
            && matches_commitment(&self.scope, generation, "closed", commitment.try_into().map_err(|_| invalid())?)?)
    }

    fn gate(&self) -> Result<File> {
        let path = self.scope.join("local-erasure-gate");
        let file = lock_file(&path)?;
        FileExt::lock_exclusive(&file).map_err(io(&path))?;
        Ok(file)
    }

    fn require_database(&self, database: Uuid, generation: u64) -> Result<()> {
        if generation == 0 || read(&self.scope.join("local-erasure-database"), 16)?.as_deref() != Some(database.as_bytes().as_slice()) {
            return Err(invalid());
        }
        Ok(())
    }
}

fn generation_name(generation: u64, kind: &str) -> String { format!("local-erasure-{generation:016x}-{kind}") }

fn matches_commitment(scope: &Path, generation: u64, kind: &str, commitment: [u8; 32]) -> Result<bool> {
    Ok(read(&scope.join(generation_name(generation, kind)), 32)?.as_deref() == Some(commitment.as_slice()))
}

fn lock_file(path: &Path) -> Result<File> {
    OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path).map_err(io(path))
}

fn persist(scope: &Path, name: &str, expected: &[u8], apple_sync: AppleSync) -> Result<()> {
    let path = scope.join(name);
    if let Some(existing) = read(&path, expected.len())? {
        if existing.as_slice() != expected { return Err(invalid()); }
        return sync_directory(scope, apple_sync).map_err(io(scope));
    }
    let mut file = tempfile::NamedTempFile::new_in(scope).map_err(io(scope))?;
    file.write_all(expected).map_err(io(&path))?;
    sync_file(file.as_file(), apple_sync).map_err(io(&path))?;
    file.persist_noclobber(&path).map_err(|error| io(&path)(error.error))?;
    sync_directory(scope, apple_sync).map_err(io(scope))
}

fn read(path: &Path, limit: usize) -> Result<Option<Vec<u8>>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io(path)(error)),
    };
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes).map_err(io(path))?;
    if bytes.len() > limit { return Err(invalid()); }
    Ok(Some(bytes))
}

fn invalid() -> Error { Error::Closed("The Local erasure custody does not match its sealed enrollment".into()) }

fn io(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    |source| Error::Io {
        path: path.to_owned(),
        source: source.into(),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn generation_admission_stays_closed_across_reopen_and_waits_for_existing_readers() {
        let directory = tempfile::tempdir().unwrap();
        let scope = directory.path().join("scope");
        fs::create_dir(&scope).unwrap();
        let owner = || LocalErasureCustody { scope: scope.clone(), apple_sync: AppleSync::Full };
        let database = Uuid::new_v4();
        let cut = [42; 32];
        persist(&scope, "local-erasure-database", database.as_bytes(), AppleSync::Full).unwrap();
        let read = owner().admit(database, 1).unwrap();
        owner().seal_admission(database, 1).unwrap();
        owner().bind_cut(database, 1, cut).unwrap();
        assert!(owner().admit(database, 1).is_err());
        assert!(!owner().finish_drain(database, 1, cut).unwrap());
        assert!(!owner().verifies_drain(database, 1, cut).unwrap());
        drop(read);
        assert!(owner().finish_drain(database, 1, cut).unwrap());
        assert!(owner().verifies_drain(database, 1, cut).unwrap());
        assert!(!owner().verifies_drain(database, 1, [43; 32]).unwrap());
        assert!(owner().admit(database, 2).is_ok());
    }
}
