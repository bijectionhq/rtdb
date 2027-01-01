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
//! An opaque journal has the same log, images and image lock. It has no `session.lock`: it keeps `cache.lock` for as long as
//! it is open if it excludes competing caches, and a family leaves takeover to the head register.
//!
//! The session lock keeps two processes from one database, and says so at once. Who may write is decided by the head register
//! of the log alone. A lock that the system lost costs an answer, never a decision.
use std::{fmt, fs::{self, DirBuilder, DirEntry, File, OpenOptions, TryLockError}, io, path::{Path, PathBuf}, sync::Arc};

use bijection_effects::fs::{SyncPolicy, sync_directory};
use bytes::Bytes;
use rtdb_local_log::Medium;

#[cfg(any(test, feature = "sim"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_turn_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod site_step;
use site_step::Part;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod site_w40_step;
use site_w40_step::{CACHE_LOCK, Claiming, IMAGE_LOCK, IMAGES, LOCK, LOG, Layout, Opening, Sighting, directory_named, file_named};
pub use site_w40_step::Kind;
pub(crate) use site_w40_step::{Profile, markers, registered_profile};

const STAGED: &str = ".tmp";

/// Another process, or another handle of this one, has the database open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AlreadyOpen;

impl fmt::Display for AlreadyOpen {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.write_str("the database is already open") }
}

impl std::error::Error for AlreadyOpen {}

impl From<AlreadyOpen> for io::Error {
    fn from(error: AlreadyOpen) -> Self { io::Error::new(io::ErrorKind::ResourceBusy, error) }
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
    fn put(&self, name: &str, bytes: Bytes) -> io::Result<()>;
    fn get(&self, name: &str) -> io::Result<Bytes>;
    fn names(&self) -> io::Result<Vec<String>>;
    /// Only the directory backend exposes unfinished files to retirement.
    fn publication_name<'a>(&self, name: &'a str) -> &'a str { name }
    /// The name is gone for good when this returns.
    fn remove(&self, name: &str) -> io::Result<()>;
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

/// Publication of the simulated site belongs to the disk that owns its fault state.
#[cfg(feature = "sim")]
pub(crate) trait SimulatedCreation: Send + Sync {
    fn initialized(&self);
    fn created(&self) -> io::Result<()>;
}

enum Creation {
    Directory(Claim),
    Existing,
    #[cfg(feature = "sim")]
    Memory(Arc<dyn SimulatedCreation>),
}

impl Site {
    pub(crate) fn connect(
        &self, key: bijection_effects::Key32, installation: rtdb_local_log::InstallationId,
        effects: rtdb_effects::Effects, opening: rtdb_local_log::Opening,
    ) -> io::Result<rtdb_local_log::Client> {
        let client = rtdb_local_log::Client::open(&self.medium, key, installation, effects, opening)?;
        #[cfg(feature = "sim")]
        if let Creation::Memory(simulation) = &self.creation { simulation.initialized(); }
        Ok(client)
    }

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
        session: Session, image_turn: Session, medium: Medium, files: Arc<dyn Files>,
        simulation: Arc<dyn SimulatedCreation>,
    ) -> Self {
        Self { session, image_turn, medium, files, creation: Creation::Memory(simulation) }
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
    directory_layout(entries)
}

fn directory_layout(entries: fs::ReadDir) -> io::Result<Layout> {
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
struct Claim {
    path: PathBuf,
    profile: Profile,
    cache: File,
}

fn claim_error(error: TryLockError, profile: Profile) -> io::Error {
    if crate::storage_step::already_open(matches!(error, TryLockError::WouldBlock), profile == Profile::Standalone) {
        io::Error::from(AlreadyOpen)
    } else {
        io::Error::from(error)
    }
}

impl Claim {
    fn acquire(path: &Path, profile: Profile) -> io::Result<Self> {
        if present(path)? { return Err(io::ErrorKind::AlreadyExists.into()); }
        unless(io::ErrorKind::AlreadyExists, private_dir(path))?;
        let path = path.canonicalize()?;
        sync_directory(path.parent().ok_or(io::ErrorKind::InvalidInput)?, SyncPolicy::Full)?;
        let cache = private_file().open(path.join(CACHE_LOCK))?;
        cache.try_lock().map_err(|error| claim_error(error, profile))?;
        // The pre-lock observation is no authority to remove even an unfinished directory.
        match site_w40_step::claiming(layout(&path)?, profile) {
            Claiming::Fresh => { private_file().create_new(true).open(path.join(markers(profile).0))?; }
            Claiming::Resumes => {}
            Claiming::Occupied => return Err(io::ErrorKind::AlreadyExists.into()),
        }
        sync_directory(&path, SyncPolicy::Full)?;
        Ok(Self { path, profile, cache })
    }

    fn clear(&self) -> io::Result<()> {
        for name in [LOG, IMAGES] {
            unless(io::ErrorKind::NotFound, fs::remove_dir_all(self.path.join(name)))?;
        }
        Ok(())
    }

    fn finish(&self) -> io::Result<()> {
        if !matches!(site_w40_step::claiming(layout(&self.path)?, self.profile), Claiming::Resumes) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "storage kind changed during creation"));
        }
        let (creating, ready) = markers(self.profile);
        fs::rename(self.path.join(creating), self.path.join(ready))?;
        sync_directory(&self.path, SyncPolicy::Full)
    }
}

/// Makes an empty site under an existing parent, or empties one whose creation was interrupted.
pub fn create(path: &Path) -> io::Result<Site> {
    let claim = Claim::acquire(path, Profile::Standalone)?;
    let session = lock(&claim.path.join(LOCK))?;
    begin(claim, session)
}

/// Installations and attachments keep the creation lock for the life of the session.
pub fn create_registered(path: &Path, kind: Kind) -> io::Result<Site> {
    let exclusive = site_w40_step::exclusive(kind);
    let claim = Claim::acquire(path, registered_profile(kind))?;
    let session: Session = if exclusive { Arc::new(claim.cache.try_clone()?) } else { Arc::new(()) };
    begin(claim, session)
}

fn begin(claim: Claim, session: Session) -> io::Result<Site> {
    let path = claim.path.clone();
    let image_turn = lock(&path.join(IMAGE_LOCK))?;
    claim.clear()?;
    private_dir(&path.join(IMAGES))?;
    sync_directory(&path, SyncPolicy::Full)?;
    Ok(directory(path, session, image_turn, Creation::Directory(claim)))
}

/// Holds the published site for one session.
pub fn open(path: &Path) -> io::Result<Site> {
    let path = published(path, Profile::Standalone)?;
    let session = lock(&path.join(LOCK))?;
    take(path, Profile::Standalone, session)
}

/// Family opens exclude creators only while they open. The head register of the log decides their takeover.
pub fn open_registered(path: &Path, kind: Kind) -> io::Result<Site> {
    let exclusive = site_w40_step::exclusive(kind);
    let profile = registered_profile(kind);
    let path = published(path, profile)?;
    let cache = OpenOptions::new().read(true).write(true).open(path.join(CACHE_LOCK))?;
    let locked = if exclusive { cache.try_lock() } else { cache.try_lock_shared() };
    locked.map_err(io::Error::from)?;
    let cache = Arc::new(cache);
    let session: Session = if exclusive { cache.clone() } else { Arc::new(()) };
    take(path, profile, session)
}

/// The host checks both parts of the site. Logkeeper validates the log's contents.
fn published(path: &Path, profile: Profile) -> io::Result<PathBuf> {
    let path = path.canonicalize()?;
    require_ready(&path, profile)?;
    if let Some(part) = site_step::missing_part(path.join(LOG).is_dir(), path.join(IMAGES).is_dir()) {
        let name = match part { Part::Log => LOG, Part::Images => IMAGES };
        return Err(io::Error::new(io::ErrorKind::NotFound, format!("the database has no {name} directory")));
    }
    Ok(path)
}

fn take(path: PathBuf, profile: Profile, session: Session) -> io::Result<Site> {
    let image_turn = lock(&path.join(IMAGE_LOCK))?;
    require_ready(&path, profile)?;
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

    fn put(&self, name: &str, bytes: Bytes) -> io::Result<()> {
        let staging = self.0.join(format!("{name}{STAGED}"));
        let live = self.0.join(name);
        // The image turn excludes concurrent staging. Discard only an interrupted private write.
        unless(io::ErrorKind::NotFound, fs::remove_file(&staging))?;
        SyncPolicy::Full.stage(&staging, &live, &bytes)?.publish()?.settle()
    }

    fn get(&self, name: &str) -> io::Result<Bytes> { fs::read(self.0.join(name)).map(Bytes::from) }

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
        if !image_turn_step::may_take(held.exclusive.strong_count(), held.shared.strong_count()) { return Err(AlreadyOpen.into()); }
        let turn = Arc::new(());
        held.exclusive = Arc::downgrade(&turn);
        Ok(turn)
    }

    pub(crate) fn guard(&self) -> io::Result<Session> {
        let mut held = self.0.lock();
        if !image_turn_step::may_share(held.exclusive.strong_count()) { return Err(AlreadyOpen.into()); }
        if let Some(turn) = held.shared.upgrade() { return Ok(turn); }
        let turn = Arc::new(());
        held.shared = Arc::downgrade(&turn);
        Ok(turn)
    }
}

/// A read keeps the published bytes alive across replacement and removal.
#[cfg(any(test, feature = "sim"))]
#[derive(Clone)]
struct SharedImage(Arc<Vec<u8>>);

#[cfg(any(test, feature = "sim"))]
impl AsRef<[u8]> for SharedImage {
    fn as_ref(&self) -> &[u8] { self.0.as_slice() }
}

/// A snapshot shares the directory until the first edit.
/// Each edit replaces a whole file, so even the overwritten image never needs copying.
#[cfg(any(test, feature = "sim"))]
#[derive(Default)]
pub(crate) struct Shelf {
    files: parking_lot::Mutex<Arc<std::collections::BTreeMap<String, SharedImage>>>,
    turns: ImageTurns,
}

#[cfg(any(test, feature = "sim"))]
impl Clone for Shelf {
    fn clone(&self) -> Self {
        Self { files: parking_lot::Mutex::new(self.files.lock().clone()), turns: ImageTurns::default() }
    }
}

#[cfg(any(test, feature = "sim"))]
impl Shelf {
    pub(crate) fn holds(&self, bytes: &[u8]) -> bool {
        !bytes.is_empty() && self.files.lock().values().any(|file| file.as_ref().windows(bytes.len()).any(|window| window == bytes))
    }
}

#[cfg(any(test, feature = "sim"))]
impl Files for Shelf {
    fn lock_images(&self) -> io::Result<Session> { self.turns.lock() }

    fn guard_images(&self) -> io::Result<Session> { self.turns.guard() }

    fn put(&self, name: &str, bytes: Bytes) -> io::Result<()> {
        let image = SharedImage(Arc::new(bytes.into()));
        Arc::make_mut(&mut self.files.lock()).insert(name.into(), image);
        Ok(())
    }

    fn get(&self, name: &str) -> io::Result<Bytes> {
        let image = self.files.lock().get(name).cloned().ok_or(io::ErrorKind::NotFound)?;
        Ok(Bytes::from_owner(image))
    }

    fn names(&self) -> io::Result<Vec<String>> { Ok(self.files.lock().keys().cloned().collect()) }

    fn remove(&self, name: &str) -> io::Result<()> {
        Arc::make_mut(&mut self.files.lock()).remove(name).map(drop).ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::site_w40_step::{Mark, marker};

    #[test]
    fn shelf_forks_share_unchanged_files_and_isolate_names_and_turns() -> io::Result<()> {
        let parent = Shelf::default();
        let _parent_turn = parent.lock_images()?;
        parent.put("root", Bytes::from_static(b"parent"))?;
        parent.put("image", Bytes::from(vec![7; 1 << 20]))?;
        let image = parent.get("image")?;
        let root = parent.get("root")?;
        let child = parent.clone();
        let _child_turn = child.lock_images()?;
        assert_eq!(child.get("root")?.as_ptr(), root.as_ptr());
        child.put("root", Bytes::from_static(b"child"))?;
        assert_eq!(parent.get("root")?.as_ref(), b"parent");
        assert_eq!(child.get("root")?.as_ref(), b"child");
        assert_eq!(child.get("image")?.as_ptr(), image.as_ptr());
        parent.remove("image")?;
        assert_eq!(parent.get("image").unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(child.get("image")?.as_ptr(), image.as_ptr());
        child.remove("image")?;
        assert!(image.iter().all(|&byte| byte == 7));
        Ok(())
    }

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
    fn directories_and_empty_files_have_distinct_site_names() {
        for name in ["log", "images"] {
            assert!(matches!(directory_named(name), Sighting::Contents));
            assert!(matches!(file_named(name), Sighting::Foreign));
        }
        assert!(matches!(file_named("session.lock"), Sighting::Standalone));
        assert!(matches!(file_named("images.lock"), Sighting::Contents));
        assert!(matches!(file_named("cache.lock"), Sighting::Shared));
        for name in ["session.lock", "images.lock", "cache.lock", "ready.family"] {
            assert!(matches!(directory_named(name), Sighting::Foreign));
        }
        for name in ["", "images.tmp", "creating.unknown", "ready.family.tmp"] {
            assert!(matches!(file_named(name), Sighting::Foreign));
            assert!(matches!(directory_named(name), Sighting::Foreign));
        }
    }

    #[test]
    fn only_the_owning_profile_can_resume_creation_or_open_a_published_site() {
        let profiles = [Profile::Standalone, Profile::Family, Profile::Installation, Profile::Attachment];
        for owner in profiles {
            for caller in profiles {
                let claim = site_w40_step::claiming(Layout::Creating(owner), caller);
                let open = site_w40_step::opening(Layout::Ready(owner), caller);
                if owner == caller {
                    assert!(matches!(claim, Claiming::Resumes));
                    assert!(matches!(open, Opening::Serves));
                } else {
                    assert!(matches!(claim, Claiming::Occupied));
                    assert!(matches!(open, Opening::OtherKind));
                }
            }
        }
    }

    #[test]
    fn each_marker_identifies_its_profile_and_publication_state() {
        for profile in [Profile::Standalone, Profile::Family, Profile::Installation, Profile::Attachment] {
            let (creating, ready) = markers(profile);
            assert!(matches!(marker(creating), Some(Mark::Creating(owner)) if owner == profile));
            assert!(matches!(marker(ready), Some(Mark::Ready(owner)) if owner == profile));
            assert!(matches!(file_named(creating), Sighting::Marker(Mark::Creating(owner)) if owner == profile));
            assert!(matches!(file_named(ready), Sighting::Marker(Mark::Ready(owner)) if owner == profile));
        }
        assert!(marker("creating.unknown").is_none());
    }

    #[test]
    fn registered_sessions_keep_the_cache_lock_only_for_installations_and_attachments() -> io::Result<()> {
        for (kind, profile, exclusive) in [
            (Kind::Family, Profile::Family, false),
            (Kind::Installation, Profile::Installation, true),
            (Kind::Attachment, Profile::Attachment, true),
        ] {
            let parent = tempfile::tempdir()?;
            let path = parent.path();
            let site = create_registered(path, kind)?;
            private_dir(&path.join(LOG))?;
            site.created()?;
            assert!(path.join(markers(profile).1).is_file());
            let cache = private_file().open(path.join(CACHE_LOCK))?;
            let check_session = |site: Site| -> io::Result<()> {
                let session = site.session.clone();
                drop(site);
                if exclusive {
                    assert!(matches!(cache.try_lock(), Err(TryLockError::WouldBlock)));
                } else {
                    cache.try_lock()?;
                    cache.unlock()?;
                }
                drop(session);
                cache.try_lock()?;
                cache.unlock()
            };
            check_session(site)?;
            check_session(open_registered(path, kind)?)?;
        }
        Ok(())
    }

    #[test]
    fn a_site_is_made_once_and_an_interrupted_creation_starts_again() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("db");
        assert!(!present(&path).unwrap());
        let site = create(&path).unwrap();
        site.files.put("a", Bytes::from_static(b"left over")).unwrap();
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
            site.files.put("survivor", Bytes::from_static(b"first"))?;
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
        fs::remove_file(path.join(markers(Profile::Standalone).1))?;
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
