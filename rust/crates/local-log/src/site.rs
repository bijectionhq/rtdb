//! Where one database is: its session, its log and its images.
//!
//! | Path | Holds |
//! |---|---|
//! | `session.lock` | a lock for as long as the database is open |
//! | `images.lock` | shared during reply delivery, exclusive during takeover and image replacement |
//! | `cache.lock` | excludes all creators, irrespective of the selected storage kind |
//! | `creating.<kind>` | the sole kind allowed to restart an interrupted creation |
//! | `ready.<kind>` | the published kind, renamed from the creation marker |
//! | `log/` | Logkeeper's local log |
//! | `images/` | the checkpoint images and their roots, all sealed |
//!
//! An opaque journal uses `journal/` in place of `images/` and `log/`. It keeps `cache.lock` instead of the standalone
//! session and image locks if the journal excludes competing caches.
//!
//! The session lock keeps two processes from one database, and says so at once. Who may write is decided by the head register
//! of the log alone. A lock that the system lost costs an answer, never a decision.
use std::{fmt, fs::{self, DirBuilder, DirEntry, File, OpenOptions, TryLockError}, io::{self, Write as _}, path::{Path, PathBuf}, sync::Arc};

use logkeeper_durable::{Disk, SyncPolicy, sync_directory};
#[cfg(feature = "sim")]
use logkeeper_local::LocalMemory;
use rtdb_journal::Kind;

mod site_step;
use site_step::Part;
mod site_w40_step;
use site_w40_step::{Claiming, Layout, Mark, Opening, Profile, Sighting};

const LOCK: &str = "session.lock";
const IMAGE_LOCK: &str = "images.lock";
#[cfg(feature = "sim")]
pub(crate) const CREATING: &str = "creating";
const LOG: &str = "log";
pub(crate) const IMAGES: &str = "images";
const STAGED: &str = ".tmp";
const CACHE_LOCK: &str = "cache.lock";
pub(crate) const JOURNAL: &str = "journal";

impl From<Kind> for Profile {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Family => Self::Family,
            Kind::Installation => Self::Installation,
            Kind::Attachment => Self::Attachment,
        }
    }
}

impl Profile {
    fn markers(self) -> (&'static str, &'static str) {
        match self {
            Self::Standalone => ("creating.standalone", "ready.standalone"),
            Self::Family => ("creating.family", "ready.family"),
            Self::Installation => ("creating.installation", "ready.installation"),
            Self::Attachment => ("creating.attachment", "ready.attachment"),
        }
    }

    fn parts(self) -> &'static [&'static str] {
        match self {
            Self::Standalone => &[LOG, IMAGES],
            Self::Family | Self::Installation | Self::Attachment => &[JOURNAL],
        }
    }
}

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
    /// Excludes every other holder until the last clone is gone. Never waits.
    fn lock_images(&self) -> io::Result<Session>;
    /// Shares the images with other replies, and excludes [`Files::lock_images`]. Never waits.
    fn guard_images(&self) -> io::Result<Session>;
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
    Memory(LocalMemory, Option<crate::Idle>),
}

/// One site, held by this opening.
pub struct Site {
    pub(crate) session: Session,
    /// Hold from before any creation or takeover until all recovery cleanup ends.
    pub(crate) image_turn: Session,
    pub(crate) medium: Medium,
    pub(crate) files: Arc<dyn Files>,
    creation: Creation,
}

enum Creation {
    Directory(Claim),
    Existing,
    #[cfg(feature = "sim")]
    Memory(crate::simulation::Simulation),
}

impl Site {
    /// The database exists from here on.
    pub(crate) fn created(&self) -> io::Result<()> {
        match &self.creation {
            Creation::Directory(claim) => claim.finish(),
            Creation::Existing => Err(io::ErrorKind::AlreadyExists.into()),
            #[cfg(feature = "sim")]
            Creation::Memory(simulation) => simulation.created(),
        }
    }

    #[cfg(feature = "sim")]
    pub(crate) fn simulated(
        session: Session, image_turn: Session, memory: LocalMemory, files: Arc<dyn Files>,
        simulation: crate::simulation::Simulation,
    ) -> Self {
        let medium = Medium::Memory(memory, simulation.idle().cloned());
        Self { session, image_turn, medium, files, creation: Creation::Memory(simulation) }
    }
}

fn marker(name: &str) -> Option<Mark> {
    for profile in [Profile::Standalone, Profile::Family, Profile::Installation, Profile::Attachment] {
        let (creating, ready) = profile.markers();
        if name == creating { return Some(Mark::Creating(profile)); }
        if name == ready { return Some(Mark::Ready(profile)); }
    }
    None
}

fn directory_named(name: &str) -> Sighting {
    match name {
        LOG | IMAGES => Sighting::Standalone,
        JOURNAL => Sighting::Journal,
        _ => Sighting::Foreign,
    }
}

fn file_named(name: &str) -> Sighting {
    match name {
        CACHE_LOCK => Sighting::Shared,
        LOCK | IMAGE_LOCK => Sighting::Standalone,
        _ => marker(name).map_or(Sighting::Foreign, Sighting::Marker),
    }
}

/// Every file of a site but those in its directories is empty.
fn sighted(entry: &DirEntry) -> io::Result<Sighting> {
    let Ok(name) = entry.file_name().into_string() else { return Ok(Sighting::Foreign) };
    let kind = entry.file_type()?;
    if kind.is_dir() { return Ok(directory_named(&name)); }
    if !kind.is_file() || entry.metadata()?.len() != 0 { return Ok(Sighting::Foreign); }
    Ok(file_named(&name))
}

fn layout(path: &Path) -> io::Result<Layout> {
    let entries = match fs::read_dir(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Layout::Vacant),
        other => other?,
    };
    let mut seen = site_w40_step::nothing_seen();
    for entry in entries {
        let Some(next) = site_w40_step::observe(seen, sighted(&entry?)?) else { return Ok(Layout::Foreign) };
        seen = next;
    }
    Ok(site_w40_step::layout_of(seen))
}

/// Whether a database was published at `path`.
pub fn present(path: &Path) -> io::Result<bool> {
    let state = layout(path)?;
    Ok(site_step::may_hold(!matches!(state, Layout::Vacant), matches!(state, Layout::Creating(_))))
}

fn require_ready(path: &Path, profile: Profile) -> io::Result<()> {
    match site_w40_step::opening(layout(path)?, profile) {
        Opening::Serves => Ok(()),
        Opening::OtherKind => Err(io::Error::new(io::ErrorKind::InvalidData, "another storage kind owns this directory")),
        Opening::Absent => Err(io::ErrorKind::NotFound.into()),
    }
}

fn private_dir(path: &Path) -> io::Result<()> {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

fn private_file() -> OpenOptions {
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

// A journal's outer directory owns cache exclusion. Keep its inner site shared
// so a family successor can take the image turn and fence an earlier writer.
fn journal_session(path: &Path) -> io::Result<Session> {
    let file = private_file().open(path)?;
    locked(file.try_lock_shared(), file)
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

/// Creation is passive. Only this exclusive holder may restart or publish the marked profile.
pub(crate) struct Claim {
    path: PathBuf,
    profile: Profile,
    cache: File,
}

impl Claim {
    fn acquire(path: &Path, profile: Profile) -> io::Result<Self> {
        if present(path)? { return Err(io::ErrorKind::AlreadyExists.into()); }
        unless(io::ErrorKind::AlreadyExists, private_dir(path))?;
        let path = path.canonicalize()?;
        sync_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?, SyncPolicy::Full)?;
        let cache = private_file().open(path.join(CACHE_LOCK))?;
        cache.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock if profile == Profile::Standalone => io::Error::from(AlreadyOpen),
            other => io::Error::from(other),
        })?;
        // The pre-lock observation is no authority to remove even an unfinished directory.
        match site_w40_step::claiming(layout(&path)?, profile) {
            Claiming::Fresh => { private_file().create_new(true).open(path.join(profile.markers().0))?; }
            Claiming::Resumes => {}
            Claiming::Occupied => return Err(io::ErrorKind::AlreadyExists.into()),
        }
        sync_directory(&path, SyncPolicy::Full)?;
        Ok(Self { path, profile, cache })
    }

    fn clear(&self) -> io::Result<()> {
        for name in self.profile.parts() {
            unless(io::ErrorKind::NotFound, fs::remove_dir_all(self.path.join(name)))?;
        }
        Ok(())
    }

    fn finish(&self) -> io::Result<()> {
        if !matches!(site_w40_step::claiming(layout(&self.path)?, self.profile), Claiming::Resumes) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "storage kind changed during creation"));
        }
        let (creating, ready) = self.profile.markers();
        fs::rename(self.path.join(creating), self.path.join(ready))?;
        sync_directory(&self.path, SyncPolicy::Full)
    }

    pub(crate) fn journal(path: &Path, kind: Kind) -> io::Result<Self> {
        let claim = Self::acquire(path, kind.into())?;
        claim.clear()?;
        Ok(claim)
    }

    pub(crate) fn directory(&self) -> PathBuf { self.path.join(JOURNAL) }

    pub(crate) fn publish(self) -> io::Result<File> {
        self.finish()?;
        Ok(self.cache)
    }
}

/// Family opens exclude creators only through the directory barrier. Logkeeper owns takeover.
pub(crate) fn open_journal(path: &Path, kind: Kind, exclusive: bool) -> io::Result<(PathBuf, Option<File>)> {
    let path = path.canonicalize()?;
    require_ready(&path, kind.into())?;
    let cache = OpenOptions::new().read(true).write(true).open(path.join(CACHE_LOCK))?;
    let locked = if exclusive { cache.try_lock() } else { cache.try_lock_shared() };
    locked.map_err(io::Error::from)?;
    require_ready(&path, kind.into())?;
    let journal = path.join(JOURNAL);
    if !journal.is_dir() { return Err(io::ErrorKind::NotFound.into()); }
    // A previous rename may have been visible when its directory sync failed.
    sync_directory(&path, SyncPolicy::Full)?;
    Ok((journal, exclusive.then_some(cache)))
}

/// Makes an empty site under an existing parent, or empties one whose creation was interrupted.
pub fn create(path: &Path) -> io::Result<Site> { create_site(path, lock) }

pub(crate) fn create_journal_log(path: &Path) -> io::Result<Site> { create_site(path, journal_session) }

fn create_site(path: &Path, session: fn(&Path) -> io::Result<Session>) -> io::Result<Site> {
    let claim = Claim::acquire(path, Profile::Standalone)?;
    let path = claim.path.clone();
    let session = session(&path.join(LOCK))?;
    let image_turn = lock(&path.join(IMAGE_LOCK))?;
    claim.clear()?;
    private_dir(&path.join(IMAGES))?;
    sync_directory(&path, SyncPolicy::Full)?;
    Ok(directory(path, session, image_turn, Creation::Directory(claim)))
}

/// Holds the published site for one session.
pub fn open(path: &Path) -> io::Result<Site> { open_site(path, lock) }

pub(crate) fn open_journal_log(path: &Path) -> io::Result<Site> { open_site(path, journal_session) }

fn open_site(path: &Path, session: fn(&Path) -> io::Result<Session>) -> io::Result<Site> {
    let path = path.canonicalize()?;
    require_ready(&path, Profile::Standalone)?;
    // The host checks both parts of the site. Logkeeper validates the log's contents.
    if let Some(part) = site_step::missing_part(path.join(LOG).is_dir(), path.join(IMAGES).is_dir()) {
        let name = match part { Part::Log => LOG, Part::Images => IMAGES };
        return Err(io::Error::new(io::ErrorKind::NotFound, format!("the database has no {name} directory")));
    }
    let session = session(&path.join(LOCK))?;
    let image_turn = lock(&path.join(IMAGE_LOCK))?;
    require_ready(&path, Profile::Standalone)?;
    // Neither an interrupted creation nor a retired root may return after this opening.
    sync_directory(&path, SyncPolicy::Full)?;
    sync_directory(&path.join(IMAGES), SyncPolicy::Full)?;
    Ok(directory(path, session, image_turn, Creation::Existing))
}

fn directory(path: PathBuf, session: Session, image_turn: Session, creation: Creation) -> Site {
    Site {
        session, image_turn, medium: Medium::Directory(path.join(LOG)), files: Arc::new(ImageDirectory(path.join(IMAGES))),
        creation,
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

/// The image lock of files in memory. A holder is a live clone of one of the two marks.
#[cfg(any(test, feature = "sim"))]
#[derive(Default)]
pub(crate) struct ImageTurns(parking_lot::Mutex<Holders>);

#[cfg(any(test, feature = "sim"))]
#[derive(Default)]
struct Holders {
    exclusive: std::sync::Weak<()>,
    shared: std::sync::Weak<()>,
}

#[cfg(any(test, feature = "sim"))]
impl ImageTurns {
    pub(crate) fn lock(&self) -> io::Result<Session> {
        let mut held = self.0.lock();
        if held.exclusive.strong_count() + held.shared.strong_count() > 0 { return Err(AlreadyOpen.into()); }
        let turn = Arc::new(());
        held.exclusive = Arc::downgrade(&turn);
        Ok(turn)
    }

    pub(crate) fn guard(&self) -> io::Result<Session> {
        let mut held = self.0.lock();
        if held.exclusive.strong_count() > 0 { return Err(AlreadyOpen.into()); }
        if let Some(turn) = held.shared.upgrade() { return Ok(turn); }
        let turn = Arc::new(());
        held.shared = Arc::downgrade(&turn);
        Ok(turn)
    }
}

/// The same files in memory.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Shelf(parking_lot::Mutex<std::collections::BTreeMap<String, Vec<u8>>>, ImageTurns);

#[cfg(test)]
impl Shelf {
    pub(crate) fn holds(&self, bytes: &[u8]) -> bool {
        !bytes.is_empty() && self.0.lock().values().any(|file| file.windows(bytes.len()).any(|window| window == bytes))
    }
}

#[cfg(test)]
impl Files for Shelf {
    fn lock_images(&self) -> io::Result<Session> { self.1.lock() }

    fn guard_images(&self) -> io::Result<Session> { self.1.guard() }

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
    fn image_turns_share_replies_and_give_one_writer_all() {
        let turns = ImageTurns::default();
        let (first, second) = (turns.guard().unwrap(), turns.guard().unwrap());
        drop(first);
        assert_eq!(turns.lock().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        drop(second);
        let writer = turns.lock().unwrap();
        let copy = writer.clone();
        drop(writer);
        assert_eq!(turns.lock().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(turns.guard().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        drop(copy);
        assert!(turns.guard().is_ok());
    }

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
    fn only_a_single_matching_incomplete_marker_can_authorize_cleanup() -> io::Result<()> {
        for extra in ["notes", "ready.standalone", "creating.family", "creating"] {
            let parent = tempfile::tempdir()?;
            let path = parent.path().join("db");
            let site = create(&path)?;
            site.files.put("survivor", b"first")?;
            drop(site);
            fs::write(path.join(extra), b"")?;
            assert!(present(&path)?);
            assert!(open(&path).is_err());
            assert_eq!(create(&path).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(fs::read(path.join(IMAGES).join("survivor"))?, b"first");
        }
        Ok(())
    }

    #[test]
    fn a_lock_alone_is_a_vacant_site_but_an_unmarked_store_is_occupied() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path();
        fs::write(path.join(CACHE_LOCK), b"")?;
        assert!(!present(path)?);
        let site = create(path)?;
        fs::create_dir(path.join(LOG))?;
        site.created()?;
        drop(site);
        fs::remove_file(path.join(Profile::Standalone.markers().1))?;
        assert!(present(path)?);
        assert!(open(path).is_err());
        assert_eq!(create(path).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert!(path.join(LOG).is_dir());
        Ok(())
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
