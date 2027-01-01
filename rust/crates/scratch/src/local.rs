//! Temporary directories that a later process can tell from every other file and remove.

use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

/// The start of the name of every temporary directory that RTDB fills.
const PREFIX: &str = "rtdb-local-";
/// The start of its name until its owner holds [`OWNER`]. Such a directory has no other content.
const UNOWNED_PREFIX: &str = ".rtdb-local-new-";
/// The file whose lock the owner holds for as long as the directory exists.
const OWNER: &str = "owner.lock";
const OWNER_MARK: &[u8] = b"rtdb/local-directory/v1\n";

/// A temporary directory of this process, removed when dropped. If the process dies first, its lock ends with it and
/// [`Self::sweep`] removes the directory.
pub struct LocalDirectory {
    path: PathBuf,
    _owner: File,
}

impl LocalDirectory {
    pub fn create_in(parent: &Path) -> io::Result<Self> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(UNOWNED_PREFIX);
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        let unowned = builder.tempdir_in(parent)?;
        let mut owner = OpenOptions::new().read(true).write(true).create_new(true).open(unowned.path().join(OWNER))?;
        owner.write_all(OWNER_MARK)?;
        owner.try_lock().map_err(lock_failed)?;
        let name = unowned.path().file_name().and_then(|name| name.to_str()?.strip_prefix(UNOWNED_PREFIX))
            .ok_or_else(|| io::Error::other("A temporary directory has an unexpected name"))?;
        // Two sweeps never see it unlocked under this name. An owned directory is never empty, so none is replaced.
        let path = parent.join(format!("{PREFIX}{name}"));
        #[cfg_attr(not(test), expect(clippy::disallowed_methods, reason = "a temporary directory may be lost in a crash"))]
        fs::rename(unowned.path(), &path)?;
        let _ = unowned.keep();
        Ok(Self { path, _owner: owner })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Removes the directories in `parent` that a dead process left, and returns how many. It leaves every other
    /// path: another name, a symbolic link, a directory without RTDB's mark, one that this user cannot read, and one
    /// whose owner lives. It tries each before it reports the first failure.
    pub fn sweep(parent: &Path) -> io::Result<usize> {
        let mut removed = 0;
        let mut failed = None;
        for entry in fs::read_dir(parent)? {
            let outcome = entry.and_then(sweep_entry);
            match outcome {
                Ok(swept) => removed += usize::from(swept),
                Err(error) => { failed.get_or_insert(error); }
            }
        }
        failed.map_or(Ok(removed), Err)
    }
}

impl Drop for LocalDirectory {
    fn drop(&mut self) {
        let _ = remove(&self.path);
    }
}

fn sweep_entry(entry: fs::DirEntry) -> io::Result<bool> {
    if !entry.file_name().to_str().is_some_and(|name| name.starts_with(PREFIX)) { return Ok(false); }
    let path = entry.path();
    let Some(_owner) = abandoned(&path)? else { return Ok(false) };
    remove(&path).map(|()| true)
}

fn open_marked_owner(directory: &Path) -> io::Result<Option<File>> {
    let owner = directory.join(OWNER);
    let is_dir = fs::symlink_metadata(directory)?.is_dir();
    let owner_is_file = fs::symlink_metadata(&owner)?.is_file();
    if !is_dir || !owner_is_file {
        return Ok(None);
    }
    let mut file = File::open(&owner)?;
    let mut mark = Vec::new();
    Read::by_ref(&mut file).take(OWNER_MARK.len() as u64 + 1).read_to_end(&mut mark)?;
    if crate::scratch_step::abandoned_entry_valid(is_dir, owner_is_file, mark == OWNER_MARK) {
        Ok(Some(file))
    } else {
        Ok(None)
    }
}

/// The lock of `directory`, taken over from its dead owner.
fn abandoned(directory: &Path) -> io::Result<Option<File>> {
    match open_marked_owner(directory) {
        Ok(Some(file)) => lock_abandoned(file),
        Ok(None) => Ok(None),
        Err(error) if crate::scratch_step::abandoned_error_ignored(
            error.kind() == io::ErrorKind::NotFound,
            error.kind() == io::ErrorKind::PermissionDenied,
        ) => Ok(None),
        Err(error) => Err(error),
    }
}

fn lock_abandoned(file: File) -> io::Result<Option<File>> {
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(error) => Err(lock_failed(error)),
    }
}

/// Removes `directory`, its owner file last: a removal that stops midway leaves a directory that a sweep still knows.
fn remove(directory: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) => return ignore_missing(error),
    };
    for entry in entries {
        remove_child(entry?)?;
    }
    fs::remove_dir_all(directory).or_else(ignore_missing)
}

fn ignore_missing(error: io::Error) -> io::Result<()> {
    if crate::scratch_step::remove_error_ignored(error.kind() == io::ErrorKind::NotFound) {
        Ok(())
    } else {
        Err(error)
    }
}

fn remove_child(entry: fs::DirEntry) -> io::Result<()> {
    if !crate::scratch_step::remove_before_owner(entry.file_name() == OWNER) {
        return Ok(());
    }
    if entry.file_type()?.is_dir() {
        fs::remove_dir_all(entry.path())
    } else {
        fs::remove_file(entry.path())
    }.or_else(ignore_missing)
}

fn lock_failed(error: TryLockError) -> io::Error {
    match error {
        TryLockError::Error(error) => error,
        TryLockError::WouldBlock => io::ErrorKind::WouldBlock.into(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// What a process that died leaves: the directory, its files and an unlocked owner file.
    pub(crate) fn abandon(parent: &Path, name: &str) -> PathBuf {
        let directory = parent.join(format!("{PREFIX}{name}"));
        fs::create_dir_all(directory.join("nested")).unwrap();
        fs::write(directory.join(OWNER), OWNER_MARK).unwrap();
        fs::write(directory.join("nested/file"), b"sealed").unwrap();
        directory
    }

    #[test]
    fn a_directory_lives_as_long_as_its_owner() {
        let parent = tempfile::tempdir().unwrap();
        let directory = LocalDirectory::create_in(parent.path()).unwrap();
        fs::write(directory.path().join("file"), b"sealed").unwrap();
        assert_eq!(LocalDirectory::sweep(parent.path()).unwrap(), 0);
        assert!(directory.path().join("file").exists());
        drop(directory);
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_sweep_removes_what_a_dead_process_left_and_nothing_else() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path();
        let left = abandon(root, "dead");
        let live = LocalDirectory::create_in(root).unwrap();
        fs::write(root.join("rtdb-local-file"), b"keep").unwrap();
        fs::create_dir(root.join("rtdb-local-unmarked")).unwrap();
        let foreign = abandon(root, "foreign");
        fs::write(foreign.join(OWNER), b"another program").unwrap();
        fs::create_dir(root.join("other")).unwrap();

        assert_eq!(LocalDirectory::sweep(root).unwrap(), 1);
        assert!(!left.exists());
        for kept in [live.path().join(OWNER), root.join("rtdb-local-file"), root.join("rtdb-local-unmarked"),
            foreign.join("nested/file"), root.join("other")] {
            assert!(kept.exists(), "{}", kept.display());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_sweep_follows_no_symbolic_link() {
        let outside = tempfile::tempdir().unwrap();
        let target = abandon(outside.path(), "target");
        let parent = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(&target, parent.path().join("rtdb-local-link")).unwrap();
        let left = abandon(parent.path(), "dead");
        std::os::unix::fs::symlink(&target, left.join("link")).unwrap();
        assert_eq!(LocalDirectory::sweep(parent.path()).unwrap(), 1);
        assert!(target.join("nested/file").exists());
    }
}
