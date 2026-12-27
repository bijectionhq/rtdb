//! Where one database is: its session, its log and its images.
//!
//! | Path | Holds |
//! |---|---|
//! | `session.lock` | a lock for as long as the database is open |
//! | `images.lock` | shared during reply delivery, exclusive during takeover and image replacement |
//! | `creating` | nothing, and only until the creation is complete |
//! | `log/` | Logkeeper's local log |
//! | `images/` | the checkpoint images and their roots, all sealed |
//!
//! An opaque journal (`journal`) is created by the same steps, with `cache.lock` and `keeper/` in place of the locks and
//! directories above.
//!
//! The session lock keeps two processes from one database, and says so at once. Who may write is decided by the head register
//! of the log alone. A lock that the system lost costs an answer, never a decision.
use std::{fmt, fs::{self, DirBuilder, File, OpenOptions, TryLockError}, io::{self, Write as _}, path::{Path, PathBuf}, sync::Arc};

use logkeeper_durable::{Disk, SyncPolicy, sync_directory};
#[cfg(feature = "sim")]
use logkeeper_local::LocalMemory;

mod site_step;
use site_step::Part;

const LOCK: &str = "session.lock";
const IMAGE_LOCK: &str = "images.lock";
pub(crate) const CREATING: &str = "creating";
const LOG: &str = "log";
pub(crate) const IMAGES: &str = "images";
const STAGED: &str = ".tmp";
/// The lock of an opaque journal.
pub(crate) const CACHE_LOCK: &str = "cache.lock";

/// Another process, or another handle of this one, has the database open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlreadyOpen;

impl fmt::Display for AlreadyOpen {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.write_str("the database is already open") }
}

impl std::error::Error for AlreadyOpen {}

impl From<AlreadyOpen> for io::Error {
    fn from(error: AlreadyOpen) -> Self { Self::new(io::ErrorKind::ResourceBusy, error) }
}

/// Keeps every other opening out until the last clone is gone.
pub(crate) type Session = Arc<dyn Send + Sync>;

/// Small named files that are replaced whole.
pub(crate) trait Files: Send + Sync {
    /// Simulated files already have exclusive ownership for the entire session.
    fn lock_images(&self) -> io::Result<Session> { Ok(Arc::new(())) }
    fn guard_images(&self) -> io::Result<Session> { Ok(Arc::new(())) }
    /// The bytes and the name are durable when this returns.
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()>;
    fn get(&self, name: &str) -> io::Result<Vec<u8>>;
    fn names(&self) -> io::Result<Vec<String>>;
    /// Only the directory backend exposes unfinished files to retirement.
    fn publication_name<'a>(&self, name: &'a str) -> &'a str { name }
    /// The name is gone for good when this returns.
    fn remove(&self, name: &str) -> io::Result<()>;
}

pub(crate) enum Medium {
    Directory(PathBuf),
    #[cfg(feature = "sim")]
    Memory(LocalMemory),
}

/// One site, held by this opening.
pub(crate) struct Site {
    pub(crate) session: Session,
    /// Hold from before any creation or takeover until all recovery cleanup ends.
    pub(crate) image_turn: Session,
    pub(crate) medium: Medium,
    pub(crate) files: Arc<dyn Files>,
    creation: Creation,
}

enum Creation {
    Directory(PathBuf),
    #[cfg(feature = "sim")]
    Memory(crate::simulation::Simulation),
}

impl Site {
    /// The database exists from here on.
    pub(crate) fn created(&self) -> io::Result<()> {
        match &self.creation {
            Creation::Directory(path) => finish(path),
            #[cfg(feature = "sim")]
            Creation::Memory(simulation) => simulation.created(),
        }
    }

    #[cfg(feature = "sim")]
    pub(crate) fn simulated(
        session: Session, memory: LocalMemory, files: Arc<dyn Files>, simulation: crate::simulation::Simulation,
    ) -> Self {
        Self { image_turn: session.clone(), session, medium: Medium::Memory(memory), files, creation: Creation::Memory(simulation) }
    }
}

/// Whether `path` holds a database or a journal. A directory with anything else in it does too: nothing is created over it,
/// and it does not open.
pub(crate) fn present(path: &Path) -> io::Result<bool> {
    let exists = path.try_exists()?;
    let creating = exists && path.join(CREATING).try_exists()?;
    if !site_step::may_hold(exists, creating) { return Ok(false); }
    for entry in fs::read_dir(path)? {
        let name = entry?.file_name();
        if name != LOCK && name != IMAGE_LOCK && name != CACHE_LOCK { return Ok(true); }
    }
    Ok(false)
}

fn private_dir(path: &Path) -> io::Result<()> {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

pub(crate) fn private_file() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.read(true).write(true).create(true).truncate(false);
    options
}

fn lock(path: &Path) -> io::Result<Session> {
    let file: File = private_file().open(path)?;
    locked(file.try_lock(), file)
}

fn locked(result: Result<(), TryLockError>, file: File) -> io::Result<Session> {
    match result {
        Ok(()) => Ok(Arc::new(file)),
        Err(TryLockError::WouldBlock) => Err(AlreadyOpen.into()),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

/// Passes over a failure of the `expected` kind: then what the step should do was done before.
fn unless(expected: io::ErrorKind, done: io::Result<()>) -> io::Result<()> {
    let failure = done.as_ref().err().map(|error| error.kind() == expected);
    if site_step::must_stop(failure) { done } else { Ok(()) }
}

/// The durable directory of a creation, under an existing parent. It is new, or an earlier creation was interrupted in it.
pub(crate) fn claim(path: &Path) -> io::Result<PathBuf> {
    if present(path)? { return Err(io::ErrorKind::AlreadyExists.into()); }
    unless(io::ErrorKind::AlreadyExists, private_dir(path))?;
    let path = path.canonicalize()?;
    sync_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?, SyncPolicy::Full)?;
    Ok(path)
}

/// Marks the claimed `path` as incomplete and removes the `parts` that an interrupted creation left. The caller holds the
/// lock that every creation in `path` takes.
pub(crate) fn begin(path: &Path, parts: &[&str]) -> io::Result<()> {
    // Another creation can have finished before this one had the lock.
    if present(path)? { return Err(io::ErrorKind::AlreadyExists.into()); }
    private_file().open(path.join(CREATING))?;
    sync_directory(path, SyncPolicy::Full)?;
    for name in parts {
        unless(io::ErrorKind::NotFound, fs::remove_dir_all(path.join(name)))?;
    }
    Ok(())
}

/// What was created in `path` exists from here on.
pub(crate) fn finish(path: &Path) -> io::Result<()> {
    fs::remove_file(path.join(CREATING))?;
    sync_directory(path, SyncPolicy::Full)
}

/// Makes an empty site under an existing parent, or empties one whose creation was interrupted.
pub(crate) fn create(path: &Path) -> io::Result<Site> {
    let path = claim(path)?;
    let session = lock(&path.join(LOCK))?;
    let image_turn = lock(&path.join(IMAGE_LOCK))?;
    begin(&path, &[LOG, IMAGES])?;
    private_dir(&path.join(IMAGES))?;
    sync_directory(&path, SyncPolicy::Full)?;
    Ok(directory(path, session, image_turn))
}

pub(crate) fn open(path: &Path) -> io::Result<Site> {
    let path = path.canonicalize()?;
    if !present(&path)? { return Err(io::ErrorKind::NotFound.into()); }
    // Logkeeper makes a log where there is none. A database that lost its log must not get a new one.
    if let Some(part) = site_step::missing_part(path.join(LOG).is_dir(), path.join(IMAGES).is_dir()) {
        let name = match part { Part::Log => LOG, Part::Images => IMAGES };
        return Err(io::Error::new(io::ErrorKind::NotFound, format!("the database has no {name} directory")));
    }
    let session = lock(&path.join(LOCK))?;
    let image_turn = lock(&path.join(IMAGE_LOCK))?;
    if !present(&path)? { return Err(io::ErrorKind::NotFound.into()); }
    // A previous unlink may be visible even though its directory sync failed.
    // Neither the creation marker nor a retired root may return after this opening.
    sync_directory(&path, SyncPolicy::Full)?;
    sync_directory(&path.join(IMAGES), SyncPolicy::Full)?;
    Ok(directory(path, session, image_turn))
}

fn directory(path: PathBuf, session: Session, image_turn: Session) -> Site {
    Site {
        session, image_turn, medium: Medium::Directory(path.join(LOG)), files: Arc::new(ImageDirectory(path.join(IMAGES))),
        creation: Creation::Directory(path),
    }
}

struct ImageDirectory(PathBuf);

impl Files for ImageDirectory {
    fn publication_name<'a>(&self, name: &'a str) -> &'a str { name.strip_suffix(STAGED).unwrap_or(name) }

    fn lock_images(&self) -> io::Result<Session> { lock(&self.0.with_file_name(IMAGE_LOCK)) }

    fn guard_images(&self) -> io::Result<Session> {
        let file = File::open(self.0.with_file_name(IMAGE_LOCK))?;
        locked(file.try_lock_shared(), file)
    }

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let mut options = private_file();
        options.truncate(true);
        let mut written = Disk(SyncPolicy::Full).create(&options, self.0.join(format!("{name}{STAGED}")), self.0.join(name))?;
        written.file().write_all(bytes)?;
        written.sync()?.publish()?.settle()?;
        Ok(())
    }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> { fs::read(self.0.join(name)) }

    fn names(&self) -> io::Result<Vec<String>> {
        fs::read_dir(&self.0)?.map(|entry| {
            entry?.file_name().into_string().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "foreign image name"))
        }).collect()
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.0.join(name))?;
        sync_directory(&self.0, SyncPolicy::Full)
    }
}

/// The same files in memory.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Shelf(parking_lot::Mutex<std::collections::BTreeMap<String, Vec<u8>>>);

#[cfg(test)]
impl Shelf {
    pub(crate) fn holds(&self, bytes: &[u8]) -> bool {
        !bytes.is_empty() && self.0.lock().values().any(|file| file.windows(bytes.len()).any(|window| window == bytes))
    }
}

#[cfg(test)]
impl Files for Shelf {
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.0.lock().insert(name.into(), bytes.into());
        Ok(())
    }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.0.lock().get(name).cloned().ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn names(&self) -> io::Result<Vec<String>> { Ok(self.0.lock().keys().cloned().collect()) }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.lock().remove(name).map(drop).ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_site_is_made_once_and_an_interrupted_creation_starts_again() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("db");
        assert!(!present(&path).unwrap());
        let site = create(&path).unwrap();
        site.files.put("a", b"left over").unwrap();
        assert_eq!(io::Error::from(AlreadyOpen).kind(), create(&path).err().unwrap().kind());
        drop(site);
        assert_eq!(open(&path).err().unwrap().kind(), io::ErrorKind::NotFound);

        let site = create(&path).unwrap();
        assert_eq!(site.files.names().unwrap(), [] as [String; 0]);
        fs::create_dir(path.join(LOG)).unwrap();
        site.created().unwrap();
        assert!(open(&path).err().unwrap().get_ref().unwrap().is::<AlreadyOpen>());
        drop(site);
        assert!(open(&path).is_ok());
        assert_eq!(create(&path).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
    }

    #[test]
    fn image_turn_excludes_takeover_even_after_losing_the_session_lock() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("db");
        let site = create(&path).unwrap();
        private_dir(&path.join(LOG)).unwrap();
        site.created().unwrap();
        let files = site.files.clone();
        drop(site);
        let first = open(&path).unwrap();
        let Site { session: _session, .. } = first;
        drop(first.image_turn);
        let turn = files.lock_images().unwrap();
        fs::remove_file(path.join(LOCK)).unwrap();
        assert!(open(&path).err().unwrap().get_ref().unwrap().is::<AlreadyOpen>());
        drop(turn);
        assert!(open(&path).is_ok());
    }

    #[test]
    fn nothing_is_created_over_a_foreign_directory() {
        let parent = tempfile::tempdir().unwrap();
        fs::write(parent.path().join("notes"), b"mine").unwrap();
        assert_eq!(create(parent.path()).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(open(parent.path()).err().unwrap().kind(), io::ErrorKind::NotFound);
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 1);
    }
}
