//! The door between the names under a storage root and a caller.
//!
//! What a caller is told survives a loss of power: an object is there, absent, gone or written only once the directory that
//! says so is synced. Reads can confirm a missing ancestor or a previously synced directory and its change count.
//! Otherwise [`RootGuard::settle`] syncs the directory under the writer lock. A failed sync gives an error.
//!
//! Two things are outside. The object of a lease is written without a barrier, and a read of one promises nothing. The stage
//! holds no object, and what it says of an upload is synced where it is told.

use std::{
    fs::{self, File},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::Weak,
};

use rtdb_blob::durable::Synced;
use parking_lot::{Mutex, MutexGuard};
use rtdb_blob::BlobMeta;
use rtdb_unit_contract::{ObjectKey, error::{Error, Result}};

use crate::{
    bucket_step,
    durability::{AppleSync, Publication, sync_entries},
    member_directory, object_metadata,
    settled::{Flush, Refused, Step, Unsettled, count_still_current, decode_change_count, is_changed, raised},
};

/// The file under a storage root whose OS lock serializes every compare-and-set on that root. It holds the count of the
/// changes to the names under the root.
pub(crate) const CAS_LOCK: &str = ".cas.lock";
/// The file under a storage root on which every open handle holds a shared OS lock for its lifetime.
pub(crate) const HOLDERS_LOCK: &str = ".holders.lock";

/// What a handle promises of the objects that it creates and reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Custody {
    /// A Settlement fact: the staged file and every parent directory up to the root are synced under the handle's
    /// [`AppleSync`] policy (`F_FULLFSYNC` by default) before the create is acknowledged or a read of the object is told.
    Durable,
    /// A Lease's holding (`rtdb_blob::LeaseSpace`): neither the staged file nor its directories are synced. A crash may lose
    /// or tear the record; its key is its content's address, so its reader refuses it rather than misreading it.
    Ephemeral,
}

/// Passive: one handle's hold on its storage root, owned by that handle (lane 14, wave-4 census S2).
/// The root, not the process, is what several handles share: a CLI and a node of one local deployment open the same
/// directory from two processes. So the hold is an OS file lock under the root, never a process-global map keyed by path.
/// Its compare-and-set lock serializes every check-then-publish on the root against every other handle, in this process
/// or another, through an OS lock on [`CAS_LOCK`]; the mutex orders this handle's own threads, which share one open file.
/// Its shared lock on [`HOLDERS_LOCK`] lasts as long as the handle, so the stage is swept only by a handle that opens
/// with no other holder anywhere, and never under another handle's in-flight staged upload or fork transfer.
pub(crate) struct RootLock {
    root: PathBuf,
    apple_sync: AppleSync,
    pub(crate) cas: Mutex<()>,
    counter: File,
    #[cfg(unix)]
    counter_identity: (u64, u64),
    #[cfg(unix)]
    counter_path: PathBuf,
    /// Taken inside `cas`, and never held through a sync, so a read does not wait for a writer's.
    names: Mutex<Names>,
    _holder: File,
}

/// Keep a single directory inline. A larger inventory needs membership checks only.
#[derive(Default)]
enum SyncedDirectories {
    #[default]
    Empty,
    One(PathBuf),
    #[allow(clippy::disallowed_types, reason = "The sync decision never depends on traversal order.")]
    Many(std::collections::HashSet<PathBuf>),
}

impl SyncedDirectories {
    fn contains(&self, directory: &Path) -> bool {
        match self {
            Self::Empty => false,
            Self::One(path) => {
                // A hit usually has the same spelling. Reject different leaf names cheaply. For aliases,
                // path ordering skips shared prefixes and still compares the complete component sequence.
                path.as_os_str() == directory.as_os_str()
                    || (path.file_name() == directory.file_name() && path.as_path().cmp(directory).is_eq())
            }
            Self::Many(paths) => paths.contains(directory),
        }
    }

    fn insert(&mut self, directory: PathBuf) {
        match self {
            Self::Empty => *self = Self::One(directory),
            Self::One(path) if *path == directory => {}
            Self::One(path) => *self = Self::Many([std::mem::take(path), directory].into()),
            Self::Many(paths) => { paths.insert(directory); }
        }
    }

    fn remove(&mut self, directory: &Path) {
        match self {
            Self::One(path) if path == directory => *self = Self::Empty,
            Self::Many(paths) => { paths.remove(directory); }
            _ => {}
        }
    }
}

/// The directories that this handle found durable.
#[derive(Default)]
struct Names {
    /// The count of changes for which `directories` holds.
    count: u64,
    directories: SyncedDirectories,
}

impl RootLock {
    /// Holds `root` without touching its stage.
    pub(crate) fn open(root: &Path, apple_sync: AppleSync) -> Result<Self> {
        let holder = lock_file(root, HOLDERS_LOCK)?;
        Self::held(root, apple_sync, holder)
    }

    /// Holds `root`, first running `sweep` when no other handle, in any process, holds it.
    pub(crate) fn open_sweeping(root: &Path, apple_sync: AppleSync, sweep: impl FnOnce() -> Result<()>) -> Result<Self> {
        let holder = lock_file(root, HOLDERS_LOCK)?;
        match holder.try_lock() {
            Ok(()) => {
                let swept = sweep();
                holder.unlock().map_err(|error| Error::io(root, error))?;
                swept?;
            }
            Err(fs::TryLockError::WouldBlock) => {}
            Err(fs::TryLockError::Error(error)) => return Err(Error::io(root, error)),
        }
        Self::held(root, apple_sync, holder)
    }

    fn held(root: &Path, apple_sync: AppleSync, holder: File) -> Result<Self> {
        holder.lock_shared().map_err(|error| Error::io(root, error))?;
        let counter = lock_file(root, CAS_LOCK)?;
        #[cfg(unix)]
        let counter_identity = {
            use std::os::unix::fs::MetadataExt;
            let stat = counter.metadata().map_err(|error| Error::io(CAS_LOCK, error))?;
            (stat.dev(), stat.ino())
        };
        Ok(Self {
            root: root.to_owned(), apple_sync, cas: Mutex::new(()), counter,
            #[cfg(unix)]
            counter_identity,
            #[cfg(unix)]
            counter_path: root.join(CAS_LOCK),
            names: Mutex::default(), _holder: holder,
        })
    }

    /// Excludes every other handle's compare-and-set on the root until the guard drops.
    pub(crate) fn lock(&self, custody: Custody) -> Result<RootGuard<'_>> {
        let exclusive = self.cas.lock();
        self.counter.lock().map_err(|error| Error::io(CAS_LOCK, error))?;
        let mut guard = RootGuard {
            _exclusive: exclusive, file: &self.counter, names: &self.names, root: &self.root,
            apple_sync: self.apple_sync, custody,
        };
        if custody == Custody::Durable {
            guard.recount()?;
        }
        Ok(guard)
    }

    pub(crate) fn path(&self, key: &ObjectKey) -> PathBuf {
        crate::directory_io::object_path(&self.root, key.as_str())
    }

    /// The file of the object `key`, for a caller that only reads. `None`: it is absent. It takes the lock only to sync.
    pub(crate) fn find(&self, key: &ObjectKey, caller: &Weak<()>, custody: Custody) -> Result<Option<File>> {
        if custody == Custody::Durable {
            // Recheck the count after opening, so it covers the name we actually saw.
            // In an unsynced directory, observe the child only under the lock.
            let directory = directory_of(&self.root, key)?;
            if self.synced_at(&directory).is_some() {
                let file = member_directory::open_regular(&self.root, key, caller)?;
                if self.is_durable(&directory) { return Ok(file); }
            } else {
                crate::directory_io::require_read_caller(caller)?;
                #[cfg(any(target_os = "linux", target_vendor = "apple"))]
                {
                    if let Some((mut guard, file)) =
                        member_directory::guarded_regular(&self.root, key, caller, || self.lock(custody))?
                    {
                        let found = file.is_some();
                        return guard.settle(&directory, Unsettled::new(file, found, Step::Before));
                    }
                    // No operation removes a directory. With the root present and
                    // a checked ancestor missing there is no directory to sync.
                    let count = self.names.lock().count;
                    if self.counter_matches(count) {
                        let missing = Unsettled::new(None, false, Step::Before);
                        return missing.settled(Flush::Nowhere(std::io::ErrorKind::NotFound))
                            .map(|(file, _)| file)
                            .map_err(|refused| Error::io(directory, refused.error.into()));
                    }
                }
            }
        }
        self.lock(custody)?.find(key, caller, Step::Before)
    }

    /// A remembered parent is a lookup hint only. Skip its components only
    /// after a fresh check of the entire directory path without any links.
    pub(crate) fn inventory_start<'a>(&self, prefix: &'a ObjectKey) -> (PathBuf, &'a str) {
        let name = prefix.as_str();
        let mut path = PathBuf::with_capacity(self.root.as_os_str().len().saturating_add(1).saturating_add(name.len()));
        // Try the parent and its parent. The decision can be one level up
        // when a whole subtree is absent. Keep the work bounded on a cold miss.
        #[cfg(target_vendor = "apple")]
        for (split, _) in name.rmatch_indices('/').take(2) {
            let parent = &name[..split];
            if !parent.contains('/') { break; }
            path.push(&self.root);
            path.push(parent);
            let remembered = self.synced_at(&path).is_some();
            if remembered && member_directory::checked_directory(&path) {
                return (path, &name[split + 1..]);
            }
            path.clear();
        }
        path.push(&self.root);
        (path, name)
    }

    /// Settle the absence observed by a prefix walk. Use the same post-read
    /// count check as an exact read of a name in this directory.
    pub(crate) fn confirm_absence(&self, directory: &Path, custody: Custody) -> Result<()> {
        if custody == Custody::Durable && self.is_durable(directory) { return Ok(()); }
        self.lock(custody)?.settle(directory, Unsettled::new((), false, Step::Before))
    }

    /// Whether this handle found `directory` durable and nobody announced a change since. Without the lock a count that is
    /// being written can be read, or none at all: then the answer is no, or the change is one that nobody has seen yet.
    /// Premise: the file system shows the eight bytes of one write as a whole. A mix of an old and a new count could equal the
    /// remembered one.
    fn is_durable(&self, directory: &Path) -> bool {
        self.synced_at(directory).is_some_and(|count| self.counter_matches(count))
    }

    /// Take the directory and its count together after the lookup. Release
    /// the mutex before asking the filesystem to confirm that count.
    fn synced_at(&self, directory: &Path) -> Option<u64> {
        let names = self.names.lock();
        names.directories.contains(directory).then_some(names.count)
    }

    /// The lock already holds this file open. Check the name still refers to
    /// that file, then read the whole counter without moving a writer's cursor.
    #[cfg(unix)]
    fn counter_matches(&self, count: u64) -> bool {
        use std::os::unix::fs::{FileExt, MetadataExt};

        let Ok(stat) = fs::metadata(&self.counter_path) else { return false };
        if (stat.dev(), stat.ino()) != self.counter_identity { return false; }
        let Some(length) = bucket_step::counter_bytes(stat.len()) else { return false };
        let mut raw = [0; 8];
        let Some(bytes) = raw.get_mut(..length) else { return false };
        let read = self.counter.read_at(bytes, 0);
        matches!(read, Ok(n) if n == length) && count_still_current(count, read.map(|_| &*bytes))
    }

    #[cfg(not(unix))]
    fn counter_matches(&self, count: u64) -> bool {
        count_still_current(count, fs::read(self.root.join(CAS_LOCK)).as_deref())
    }
}

fn directory_of(root: &Path, key: &ObjectKey) -> Result<PathBuf> {
    let mut directory = crate::directory_io::object_path(root, key.as_str());
    if !directory.pop() { return Err(Error::InvalidKey(key.to_string())); }
    Ok(directory)
}

fn lock_file(root: &Path, name: &str) -> Result<File> {
    let path = root.join(name);
    fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)
        .map_err(|error| Error::io(&path, error))
}

/// One operation's exclusion on its root, and the only way from a name under the root to an answer.
pub(crate) struct RootGuard<'a> {
    _exclusive: MutexGuard<'a, ()>,
    file: &'a File,
    names: &'a Mutex<Names>,
    root: &'a Path,
    apple_sync: AppleSync,
    custody: Custody,
}

impl Drop for RootGuard<'_> {
    fn drop(&mut self) {
        // An unlock that fails leaves the lock to the file's close when its handle drops.
        let _ = self.file.unlock();
    }
}

impl RootGuard<'_> {
    /// Reads the count of changes, and forgets every directory if another handle raised it.
    fn recount(&mut self) -> Result<()> {
        let failed = |error| Error::io(CAS_LOCK, error);
        let invalid = || {
            failed(std::io::Error::new(std::io::ErrorKind::InvalidData, "the lock file holds no count of changes"))
        };
        let length = bucket_step::counter_bytes(self.file.metadata().map_err(failed)?.len()).ok_or_else(invalid)?;
        let mut raw = [0; 8];
        let bytes = raw.get_mut(..length).ok_or_else(invalid)?;
        self.file.rewind().map_err(failed)?;
        self.file.read_exact(bytes).map_err(failed)?;
        let count = decode_change_count(bytes).ok_or_else(invalid)?;
        let mut names = self.names.lock();
        if is_changed(names.count, count) {
            *names = Names { count, directories: Default::default() };
        }
        Ok(())
    }

    /// Says to every handle that a name in `directory` is about to change. Until it is synced again, nobody counts it as
    /// durable, also not after this change fails half way.
    fn announce(&mut self, directory: &Path) -> Result<()> {
        let failed = |error| Error::io(CAS_LOCK, error);
        let mut names = self.names.lock();
        let next = raised(names.count)
            .ok_or_else(|| failed(std::io::Error::other("the storage root has no change left")))?;
        names.directories.remove(directory);
        self.file.rewind().map_err(failed)?;
        self.file.write_all(&next.to_be_bytes()).map_err(failed)?;
        names.count = next;
        Ok(())
    }

    /// Gives out what `directory` showed, or the change that was made in it, once that survives a loss of power.
    pub(crate) fn settle<T>(&mut self, directory: &Path, shown: Unsettled<T>) -> Result<T> {
        let flush = match self.custody {
            Custody::Ephemeral => Flush::Lease,
            Custody::Durable => self.flush_directory(directory),
        };
        match shown.settled(flush) {
            Ok((told, durable)) => {
                self.remember_durable(directory, durable);
                Ok(told)
            }
            Err(refused) => Err(refused_error(refused)),
        }
    }

    fn flush_directory(&self, directory: &Path) -> Flush<Error> {
        if self.names.lock().directories.contains(directory) {
            return Flush::Known;
        }
        let ran = sync_entries(directory, self.root, self.apple_sync);
        let missing = ran.as_ref().is_err_and(is_missing);
        let root_present = missing && self.root.is_dir();
        crate::settled::flush_result(ran, missing, root_present)
    }

    fn remember_durable(&self, directory: &Path, durable: bool) {
        if durable {
            self.names.lock().directories.insert(directory.to_owned());
        }
    }

    /// The file of the object `key`. `None`: it is absent.
    pub(crate) fn find(&mut self, key: &ObjectKey, caller: &Weak<()>, step: Step) -> Result<Option<File>> {
        let file = member_directory::open_regular(self.root, key, caller)?;
        let found = file.is_some();
        let directory = directory_of(self.root, key)?;
        self.settle(&directory, Unsettled::new(file, found, step))
    }

    /// What is stored of the object `key`. A missing one is an error.
    pub(crate) fn meta(&mut self, key: &ObjectKey, caller: &Weak<()>, step: Step) -> Result<BlobMeta> {
        let file = self.find(key, caller, step)?.ok_or_else(|| Error::MissingObject(key.to_string()))?;
        object_metadata::read(&file, &self.root.join(key.as_str()), key)
    }

    /// Hold the page until every observation, including a vanished file, has settled.
    pub(crate) fn inventory_files(
        &mut self, keys: &[ObjectKey], caller: &Weak<()>, mut entries: Vec<BlobMeta>,
    ) -> Result<Vec<BlobMeta>> {
        #[cfg(any(target_os = "linux", target_vendor = "apple"))]
        {
            let Some((first, rest)) = keys.split_first() else { return Ok(entries) };
            let directory = directory_of(self.root, first)?;
            let before = entries.len();
            member_directory::visit_siblings(self.root, first, rest, caller, |file, path, key| {
                entries.push(object_metadata::read(file, path, key)?);
                Ok(())
            })?;
            let found = entries.len() != before;
            self.settle(&directory, Unsettled::new(entries, found, Step::Before))
        }
        #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
        {
            for key in keys {
                match self.meta(key, caller, Step::Before) {
                    Ok(meta) => entries.push(meta),
                    Err(Error::MissingObject(_)) => (),
                    Err(error) => return Err(error),
                }
            }
            Ok(entries)
        }
    }

    /// Links `staged` at `key` iff that is absent, durably.
    pub(crate) fn create(&mut self, key: &ObjectKey, staged: Synced<Publication<'_>>) -> Result<bool> {
        let directory = directory_of(self.root, key)?;
        fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
        self.announce(&directory)?;
        let failed = |error| Error::io(self.root.join(key.as_str()), error);
        match staged.publish_new().map_err(failed)? {
            Some(published) => {
                published.settle().map_err(|error| failed(error).after_change())?;
                self.names.lock().directories.insert(directory);
                Ok(true)
            }
            // The writer that came first may have stopped before its own sync, and the caller may take its object as published.
            None => self.settle(&directory, Unsettled::new(false, true, Step::After)),
        }
    }

    /// Puts `staged` in place of what has the name `key`, durably.
    pub(crate) fn replace(&mut self, key: &ObjectKey, staged: Synced<Publication<'_>>) -> Result<()> {
        let directory = directory_of(self.root, key)?;
        self.announce(&directory)?;
        let failed = |error| Error::io(self.root.join(key.as_str()), error);
        let published = staged.publish().map_err(failed)?;
        published.settle().map_err(|error| failed(error).after_change())?;
        self.names.lock().directories.insert(directory);
        Ok(())
    }

    /// Removes the object `key`, durably. `false`: it was absent, and an earlier attempt may have removed it without its sync.
    pub(crate) fn remove(&mut self, key: &ObjectKey) -> Result<bool> {
        let directory = directory_of(self.root, key)?;
        self.announce(&directory)?;
        let path = self.root.join(key.as_str());
        let gone = match fs::remove_file(&path) {
            Ok(()) => Unsettled::new(true, true, Step::After),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Unsettled::new(false, false, Step::After),
            Err(error) => return Err(Error::io(&path, error)),
        };
        self.settle(&directory, gone)
    }
}

fn refused_error(refused: Refused<Error>) -> Error {
    if refused.unknown { refused.error.after_change() } else { refused.error }
}

fn is_missing(error: &Error) -> bool {
    matches!(error, Error::Io { source, .. } if source.kind() == std::io::ErrorKind::NotFound)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::durability::barriers;

    const FSYNC: AppleSync = AppleSync::Fsync;

    /// What `ask` answers, and whether it issued a barrier.
    fn syncing<T>(ask: impl FnOnce() -> T) -> (T, bool) {
        let before = barriers();
        let answer = ask();
        (answer, barriers() > before)
    }

    fn staged<'a>(root: &'a Path, key: &ObjectKey) -> Synced<Publication<'a>> {
        let path = root.join("staged");
        fs::write(&path, b"x").unwrap();
        let file = File::options().write(true).open(&path).unwrap();
        rtdb_blob::durable::Written::opened(Publication { root, apple_sync: FSYNC }, &path, &root.join(key.as_str()), file)
            .sync().unwrap()
    }

    #[test]
    fn recount_accepts_only_an_empty_or_complete_counter_under_exclusion() {
        let disk = tempfile::tempdir().unwrap();
        let lock = RootLock::open(disk.path(), FSYNC).unwrap();
        let counter = disk.path().join(CAS_LOCK);
        for length in (1..8).chain([9, 65536]) {
            fs::write(&counter, vec![0; length]).unwrap();
            assert!(matches!(lock.lock(Custody::Durable),
                Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::InvalidData));
        }
        for count in [u64::MAX, 0x0102_0304_0506_0708, 0] {
            fs::write(&counter, count.to_be_bytes()).unwrap();
            let _guard = lock.lock(Custody::Durable).unwrap();
            assert_eq!(lock.names.lock().count, count);
        }
        fs::write(&counter, []).unwrap();
        let _guard = lock.lock(Custody::Durable).unwrap();
        assert_eq!(lock.names.lock().count, 0);
    }

    #[test]
    fn publication_directory_matches_the_parent_of_each_object() {
        for root in [Path::new("root"), Path::new("root/nested"), Path::new("")] {
            for name in ["file", "a/file", "a/b/c/file"] {
                let key = ObjectKey::new(name).unwrap();
                assert_eq!(directory_of(root, &key).unwrap(), root.join(name).parent().unwrap());
            }
        }
    }

    #[test]
    fn an_inventory_group_settles_again_after_another_handle_removes_a_sibling() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let (one, two) = (RootLock::open(root, FSYNC).unwrap(), RootLock::open(root, FSYNC).unwrap());
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        fs::create_dir(root.join("data")).unwrap();
        fs::write(root.join("data/a"), b"a").unwrap();
        fs::write(root.join("data/b"), b"bb").unwrap();
        let keys = ["data/a", "data/gone", "data/b"].map(|key| ObjectKey::new(key).unwrap());
        let inventory = || one.lock(Custody::Durable).unwrap().inventory_files(&keys, &worker, Vec::new());
        let (first, ran) = syncing(inventory);
        assert!(ran);
        let first = first.unwrap();
        assert_eq!(first.iter().map(|m| (m.key.as_str(), m.size)).collect::<Vec<_>>(), [("data/a", 1), ("data/b", 2)]);
        let (same, ran) = syncing(inventory);
        assert!(!ran);
        assert_eq!(same.unwrap(), first);
        assert!(two.lock(Custody::Durable).unwrap().remove(&keys[0]).unwrap());
        let (next, ran) = syncing(inventory);
        assert!(ran);
        assert_eq!(next.unwrap(), first[1..]);
        drop(caller);
        assert!(matches!(inventory(), Err(Error::Closed(_))));
    }

    #[test]
    fn an_answer_syncs_its_directory_once_and_again_after_a_change_of_another_handle() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let (one, two) = (RootLock::open(root, FSYNC).unwrap(), RootLock::open(root, FSYNC).unwrap());
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let (here, gone) = (ObjectKey::new("a/here").unwrap(), ObjectKey::new("a/gone").unwrap());
        // A writer that died between its change and its sync leaves a name like this one.
        fs::create_dir(root.join("a")).unwrap();
        fs::write(root.join("a/here"), b"x").unwrap();
        let find = |lock: &RootLock, key: &ObjectKey| {
            syncing(|| lock.lock(Custody::Durable).unwrap().find(key, &worker, Step::Before).unwrap().is_some())
        };
        assert_eq!(find(&one, &here), (true, true), "a read syncs first");
        assert_eq!(find(&one, &here), (true, false), "and remembers it");
        assert_eq!(find(&one, &gone), (false, false));
        assert_eq!(find(&two, &gone), (false, true), "an absence syncs first");
        assert_eq!(syncing(|| two.lock(Custody::Durable).unwrap().remove(&gone).unwrap()), (false, true));
        assert_eq!(find(&two, &here), (true, false), "a handle keeps what it synced itself");
        assert_eq!(find(&one, &here), (true, true), "the other one may not rely on it");
        assert_eq!(syncing(|| two.lock(Custody::Durable).unwrap().remove(&here).unwrap()), (true, true));
        assert_eq!(find(&one, &here), (false, true));
    }

    #[test]
    fn inventory_settles_an_absence_again_after_another_handle_changes_a_sibling() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let one = RootLock::open(root, FSYNC).unwrap();
        let two = RootLock::open(root, FSYNC).unwrap();
        let directory = root.join("a");
        fs::create_dir(&directory).unwrap();
        let observe = || syncing(|| one.confirm_absence(&directory, Custody::Durable).unwrap()).1;
        assert!(observe());
        assert!(!observe());
        let key = ObjectKey::new("a/sibling").unwrap();
        two.lock(Custody::Durable).unwrap().create(&key, staged(root, &key)).unwrap();
        assert!(observe(), "the other handle invalidated this observation");
        assert!(!observe());
    }

    #[test]
    fn directory_invalidation_follows_path_components_and_leaves_siblings_alone() {
        let disk = tempfile::tempdir().unwrap();
        let lock = RootLock::open(disk.path(), FSYNC).unwrap();
        let branch = disk.path().join("tree");
        let alias = branch.join("./branch/");
        let target = branch.join("branch");
        let sibling = branch.join("branch-2");
        fs::create_dir_all(&target).unwrap();
        fs::create_dir(&sibling).unwrap();
        let mut guard = lock.lock(Custody::Durable).unwrap();
        guard.settle(&target, Unsettled::new((), false, Step::Before)).unwrap();
        assert!(lock.synced_at(&target).is_some());
        assert!(lock.synced_at(&alias).is_some());
        assert!(lock.synced_at(&sibling).is_none());
        assert!(lock.synced_at(&sibling.join("branch")).is_none());
        guard.settle(&sibling, Unsettled::new((), false, Step::Before)).unwrap();
        assert!(lock.synced_at(&alias).is_some());
        guard.announce(&alias).unwrap();
        assert_eq!(lock.synced_at(&target), None);
        assert!(lock.synced_at(&sibling).is_some());
        assert!(syncing(|| guard.settle(&target, Unsettled::new((), false, Step::Before)).unwrap()).1);
    }

    #[test]
    fn a_read_of_a_known_directory_waits_for_no_writer() {
        let disk = tempfile::tempdir().unwrap();
        let lock = RootLock::open(disk.path(), FSYNC).unwrap();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let key = ObjectKey::new("a/object").unwrap();
        lock.lock(Custody::Durable).unwrap().create(&key, staged(disk.path(), &key)).unwrap();
        let mut writer = lock.lock(Custody::Durable).unwrap();
        let read = syncing(|| lock.find(&key, &worker, Custody::Durable).unwrap().is_some());
        assert_eq!(read, (true, false), "it neither syncs nor takes the lock that this thread holds");
        let absent = syncing(|| lock.confirm_absence(&disk.path().join("a"), Custody::Durable).unwrap());
        assert!(!absent.1, "an inventory absence needs no writer lock either");
        writer.announce(&disk.path().join("a")).unwrap();
        assert!(!lock.is_durable(&disk.path().join("a")), "an announced change ends that");
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    #[test]
    fn a_missing_ancestor_does_not_count_as_a_synced_directory() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let lock = RootLock::open(root, FSYNC).unwrap();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let key = ObjectKey::new("not/yet/created").unwrap();
        let find = || lock.find(&key, &worker, Custody::Durable);
        assert_eq!(syncing(|| find().unwrap().is_some()), (false, false));
        assert!(lock.synced_at(&root.join("not/yet")).is_none());
        fs::write(root.join(CAS_LOCK), b"torn").unwrap();
        assert!(find().is_err());
        fs::write(root.join(CAS_LOCK), 1u64.to_be_bytes()).unwrap();
        fs::create_dir_all(root.join("not/yet")).unwrap();
        assert_eq!(syncing(|| find().unwrap().is_some()), (false, true));
        assert_eq!(syncing(|| find().unwrap().is_some()), (false, false));
    }

    #[test]
    fn a_change_after_reading_the_directory_invalidates_the_observed_count() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let lock = RootLock::open(root, FSYNC).unwrap();
        let peer = RootLock::open(root, FSYNC).unwrap();
        let key = ObjectKey::new("object").unwrap();
        lock.confirm_absence(root, Custody::Durable).unwrap();
        let before = lock.synced_at(root).unwrap();
        peer.lock(Custody::Durable).unwrap().create(&key, staged(root, &key)).unwrap();
        assert!(!lock.counter_matches(before));
        assert!(!lock.is_durable(root));
        assert!(syncing(|| lock.confirm_absence(root, Custody::Durable).unwrap()).1);
        assert!(lock.is_durable(root));
        assert!(!lock.counter_matches(before));
    }

    #[test]
    fn a_cached_sync_requires_a_readable_complete_matching_count() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let lock = RootLock::open(root, FSYNC).unwrap();
        let counter = root.join(CAS_LOCK);
        assert!(!lock.is_durable(root));
        lock.lock(Custody::Durable).unwrap().settle(root, Unsettled::new((), true, Step::Before)).unwrap();
        assert!(lock.is_durable(root));
        fs::write(&counter, [0; 7]).unwrap();
        assert!(!lock.is_durable(root));
        fs::write(&counter, 1u64.to_be_bytes()).unwrap();
        assert!(!lock.is_durable(root));
        fs::write(&counter, 0u64.to_be_bytes()).unwrap();
        assert!(lock.is_durable(root));
        assert!(!count_still_current(0, Err(std::io::ErrorKind::PermissionDenied)));
        fs::write(&counter, [0; 9]).unwrap();
        assert!(!lock.is_durable(root));
        #[cfg(unix)]
        {
            fs::rename(&counter, root.join("previous")).unwrap();
            assert!(!lock.is_durable(root));
            fs::write(&counter, 0u64.to_be_bytes()).unwrap();
            assert!(!lock.is_durable(root));
        }
    }

    #[test]
    fn a_create_syncs_the_name_that_it_makes_or_finds() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let lock = RootLock::open(root, FSYNC).unwrap();
        let key = ObjectKey::new("a/b/object").unwrap();
        for made in [true, false] {
            let file = staged(root, &key);
            assert_eq!(syncing(|| lock.lock(Custody::Durable).unwrap().create(&key, file).unwrap()), (made, true));
        }
    }

    #[test]
    fn an_answer_without_its_directory_is_an_absence_and_nothing_else() {
        let disk = tempfile::tempdir().unwrap();
        let lock = RootLock::open(disk.path(), FSYNC).unwrap();
        let nowhere = disk.path().join("never/made");
        let mut guard = lock.lock(Custody::Durable).unwrap();
        assert!(!guard.settle(&nowhere, Unsettled::new(false, false, Step::Before)).unwrap());
        assert!(guard.settle(&nowhere, Unsettled::new(true, true, Step::Before)).is_err());
        let outside = disk.path().join("../elsewhere");
        assert!(guard.settle(&outside, Unsettled::new((), false, Step::After)).unwrap_err().is_unknown_write());
        drop(guard);
        fs::write(disk.path().join(CAS_LOCK), b"torn").unwrap();
        assert!(lock.lock(Custody::Durable).is_err(), "without a count nobody knows what changed");
    }

    #[test]
    fn a_lease_is_read_without_a_barrier() {
        let disk = tempfile::tempdir().unwrap();
        let lock = RootLock::open(disk.path(), FSYNC).unwrap();
        let caller = Arc::new(());
        let key = ObjectKey::new("lease").unwrap();
        fs::write(disk.path().join("lease"), b"x").unwrap();
        let read = syncing(|| lock.lock(Custody::Ephemeral).unwrap().find(&key, &Arc::downgrade(&caller), Step::Before).unwrap().is_some());
        assert_eq!(read, (true, false));
    }
}
