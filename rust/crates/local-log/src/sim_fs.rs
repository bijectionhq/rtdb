//! Single-writer crash model for the embedded journal. Names and file contents
//! have independent barriers. Open handles follow inode numbers across rename.
use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    io::{
        self,
        Read,
        Write,
    },
    path::{
        Path,
        PathBuf,
    },
    sync::{
        Arc,
        Mutex,
        MutexGuard,
    },
};

mod sim_fs_step;
use sim_fs_step as step;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SimFsStats {
    pub reads: u64,
    pub writes: u64,
    pub syncs: u64,
    pub dir_syncs: u64,
    pub crashes: u64,
    pub torn_tails: u64,
    pub dropped_renames: u64,
}

#[derive(Clone, Default)]
struct Inode {
    live: Arc<Vec<u8>>,
    // Appends leave the durable prefix intact. Only overwrites or truncation
    // need a separate image, so ordinary WAL sync is constant time.
    synced: usize,
    backup: Option<Arc<Vec<u8>>>,
    /// A failed sync gave up the bytes from `synced` to here. They stay
    /// readable, and no sync of this file makes them durable.
    lost: usize,
}

impl Inode {
    fn edit(&mut self, start: usize) -> &mut Vec<u8> {
        if step::needs_backup(start, self.synced, self.backup.is_some()) {
            self.backup = Some(self.live.clone());
        }
        Arc::make_mut(&mut self.live)
    }

    /// Leaves what a crash leaves of the file, and tells how many pending bytes that keeps.
    fn tear(&mut self, wal: bool, torn_bytes: usize) -> usize {
        let backup = self.backup.take();
        let kept = step::torn_tail(backup.is_some(), wal, torn_bytes, self.live.len(), self.synced);
        if let Some(backup) = backup {
            self.live = backup;
        }
        self.synced += kept;
        self.lost = 0;
        if step::overhangs(self.live.len(), self.synced) {
            Arc::make_mut(&mut self.live).truncate(self.synced);
        }
        kept
    }

    fn settle(&mut self) {
        if step::makes_durable(self.lost, self.synced) {
            self.synced = self.live.len();
            self.backup = None;
        }
    }
}

type Names = BTreeMap<PathBuf, u64>;

#[derive(Default)]
struct Disk {
    live: Names,
    stable: Names,
    files: BTreeMap<u64, Inode>,
    next: u64,
    locked: BTreeSet<u64>,
    generation: u64,
    stop_wal: bool,
    /// How many renames still succeed before one is interrupted.
    stop_rename: Option<usize>,
    stats: SimFsStats,
    /// The disk before each change since the recording began.
    #[cfg(any(test, feature = "test-support"))]
    images: Option<Vec<Arc<SimFs>>>,
}

impl Disk {
    /// The disk image, without the process locks and armed interrupts.
    fn image(&self) -> Self {
        Self {
            live: self.live.clone(),
            stable: self.stable.clone(),
            files: self.files.clone(),
            next: self.next,
            generation: self.generation,
            stats: self.stats,
            ..Self::default()
        }
    }

    /// Every change to names, bytes or barriers calls this first.
    fn before_change(&mut self) {
        #[cfg(any(test, feature = "test-support"))]
        if self.images.is_some() {
            let image = Arc::new(SimFs(Mutex::new(self.image())));
            self.images.get_or_insert_default().push(image);
        }
    }

    fn create(&mut self, path: &Path) -> u64 {
        self.before_change();
        self.next += 1;
        self.files.insert(self.next, Inode::default());
        self.live.insert(path.to_owned(), self.next);
        self.next
    }

    fn names_wal(&self, file: u64) -> bool {
        self.live.iter().any(|(path, id)| *id == file && path.ends_with("wal"))
    }

    /// As Linux does it after a failed sync: the pages are clean now and stay readable, so no later sync of this file
    /// writes them.
    fn give_up(&mut self, file: u64) {
        if let Some(file) = self.files.get_mut(&file) {
            file.lost = file.live.len();
        }
    }
}

#[derive(Default)]
pub struct SimFs(Mutex<Disk>);

impl SimFs {
    fn disk(&self) -> MutexGuard<'_, Disk> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn stats(&self) -> SimFsStats {
        self.disk().stats
    }

    /// Copy the disk image, sharing file bytes until a write. Process locks
    /// and armed interrupts belong to the parent only.
    pub fn fork_snapshot(&self) -> Arc<Self> {
        Arc::new(Self(Mutex::new(self.disk().image())))
    }

    /// Keep the disk image before each change from here on.
    #[cfg(any(test, feature = "test-support"))]
    pub fn record_images(&self) {
        self.disk().images = Some(Vec::new());
    }

    /// The images kept so far, in order.
    #[cfg(any(test, feature = "test-support"))]
    pub fn images(&self) -> Vec<Arc<Self>> {
        self.disk().images.clone().unwrap_or_default()
    }

    pub fn interrupt_next_wal_sync(&self) {
        self.disk().stop_wal = true;
    }

    pub fn interrupt_next_rename(&self) {
        self.interrupt_rename_after(0);
    }

    /// Let `count` renames succeed, and report a failure of the one after them
    /// although it changed the name.
    pub fn interrupt_rename_after(&self, count: usize) {
        self.disk().stop_rename = Some(count);
    }

    /// Keep at most this many bytes of each pending WAL append, always
    /// leaving a strict prefix. Zero loses all unsynced data.
    #[allow(clippy::expect_used, reason = "`sync_dir` keeps the inode of every name it publishes.")]
    pub fn crash(&self, torn_bytes: usize) {
        let mut d = self.disk();
        d.stats.crashes += 1;
        d.generation += 1;
        d.locked.clear();
        d.stop_wal = false;
        d.stop_rename = None;
        let stable = d.stable.clone();
        let mut files = BTreeMap::new();
        for (path, id) in &stable {
            let dropped = step::renamed_over(*id, d.live.get(path).copied());
            d.stats.dropped_renames += u64::from(dropped);
            let mut file = d.files.remove(id).expect("published inode");
            let kept = file.tear(path.ends_with("wal"), torn_bytes);
            d.stats.torn_tails += u64::from(kept > 0);
            files.insert(*id, file);
        }
        d.files = files;
        d.live = stable;
    }

    pub fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let mut d = self.disk();
        d.stats.reads += 1;
        let id = d.live.get(path).ok_or(io::ErrorKind::NotFound)?;
        Ok(d.files.get(id).ok_or(io::ErrorKind::NotFound)?.live.as_ref().clone())
    }

    pub fn len(&self, path: &Path) -> Option<u64> {
        let d = self.disk();
        d.files.get(d.live.get(path)?).map(|file| file.live.len() as u64)
    }

    pub fn open(self: &Arc<Self>, path: &Path, create: bool) -> io::Result<SimFile> {
        let mut d = self.disk();
        let held = d.live.get(path).copied();
        let id = match held {
            Some(id) => id,
            None if create => d.create(path),
            None => return Err(io::ErrorKind::NotFound.into()),
        };
        Ok(SimFile {
            fs: self.clone(),
            id,
            generation: d.generation,
            offset: 0,
            locked: false,
        })
    }

    pub fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut d = self.disk();
        d.before_change();
        let id = d.live.remove(from).ok_or(io::ErrorKind::NotFound)?;
        d.live.insert(to.to_owned(), id);
        let (left, interrupted) = step::count_rename(d.stop_rename);
        d.stop_rename = left;
        if interrupted { Err(io::Error::other("interrupted after rename")) } else { Ok(()) }
    }

    pub fn sync_dir(&self, dir: &Path) {
        let mut d = self.disk();
        d.before_change();
        d.stats.dir_syncs += 1;
        let Disk {
            stable,
            live,
            files,
            ..
        } = &mut *d;
        stable.retain(|p, _| p.parent() != Some(dir));
        for (path, id) in live.iter().filter(|(p, _)| p.parent() == Some(dir)) {
            stable.insert(path.clone(), *id);
        }
        // The journal never uses a replaced handle after the directory
        // barrier in inline mode.
        files.retain(|id, _| stable.values().chain(live.values()).any(|n| n == id));
    }
}

pub struct SimFile {
    fs: Arc<SimFs>,
    id: u64,
    generation: u64,
    offset: usize,
    locked: bool,
}

fn stale() -> io::Error {
    io::Error::other("stale simulated file")
}

impl SimFile {
    fn disk(&self) -> io::Result<MutexGuard<'_, Disk>> {
        let d = self.fs.disk();
        if !step::is_current(self.generation, d.generation, d.files.contains_key(&self.id)) {
            return Err(stale());
        }
        Ok(d)
    }

    pub fn require_live(&self) -> io::Result<()> {
        self.disk().map(drop)
    }

    pub fn try_lock(&mut self) -> io::Result<()> {
        if !self.disk()?.locked.insert(self.id) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.locked = true;
        Ok(())
    }

    pub fn set_len(&self, len: u64) -> io::Result<()> {
        let mut d = self.disk()?;
        d.before_change();
        let file = d.files.get_mut(&self.id).ok_or_else(stale)?;
        let len = usize::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
        file.edit(len).resize(len, 0);
        Ok(())
    }

    pub fn sync(&self) -> io::Result<()> {
        let mut d = self.disk()?;
        if d.stop_wal && d.names_wal(self.id) {
            d.stop_wal = false;
            d.give_up(self.id);
            return Err(io::Error::other("interrupted before WAL sync"));
        }
        d.before_change();
        d.files.get_mut(&self.id).ok_or_else(stale)?.settle();
        d.stats.syncs += 1;
        Ok(())
    }
}

impl Drop for SimFile {
    fn drop(&mut self) {
        if self.locked
            && let Ok(mut d) = self.disk()
        {
            d.locked.remove(&self.id);
        }
    }
}

impl Read for SimFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut d = self.disk()?;
        d.stats.reads += 1;
        let mut data = d.files.get(&self.id).ok_or_else(stale)?.live.get(self.offset..).unwrap_or_default();
        let n = data.read(buf)?;
        drop(d);
        self.offset += n;
        Ok(n)
    }
}

impl Write for SimFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut d = self.disk()?;
        d.before_change();
        d.stats.writes += 1;
        let file = d.files.get_mut(&self.id).ok_or_else(stale)?;
        let bytes = file.edit(self.offset);
        let end = step::write_end(self.offset, buf.len()).ok_or(io::ErrorKind::InvalidInput)?;
        bytes.resize(step::grown(bytes.len(), end), 0);
        bytes.get_mut(self.offset..end).ok_or_else(stale)?.copy_from_slice(buf);
        drop(d);
        self.offset = end;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// RTDB chooses the simulated journal names and barriers. The installation
/// supplies a live writer lease and its deterministic source of incarnations.
struct JournalDisk {
    fs: Arc<SimFs>,
    root: PathBuf,
    guard: Box<dyn Fn() -> io::Result<Arc<dyn Send + Sync>> + Send + Sync>,
    incarnation: Box<dyn Fn() -> io::Result<[u8; 16]> + Send + Sync>,
}

impl SimFs {
    pub fn journal(
        self: &Arc<Self>, root: PathBuf,
        guard: impl Fn() -> io::Result<Arc<dyn Send + Sync>> + Send + Sync + 'static,
        incarnation: impl Fn() -> io::Result<[u8; 16]> + Send + Sync + 'static,
    ) -> crate::Simulated {
        crate::Simulated(Box::new(JournalDisk {
            fs: self.clone(), root, guard: Box::new(guard), incarnation: Box::new(incarnation),
        }))
    }
}

impl JournalDisk {
    fn path(&self, file: crate::SimFile) -> PathBuf {
        self.root.join(match file {
            crate::SimFile::Root => "checkpoint.bin",
            crate::SimFile::Tail => "wal",
        })
    }
}

impl crate::Disk for JournalDisk {
    fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>> { (self.guard)() }

    fn draw_incarnation(&self) -> io::Result<[u8; 16]> {
        let _held = self.answer_guard()?;
        (self.incarnation)()
    }

    fn read(&self, file: crate::SimFile) -> io::Result<Vec<u8>> {
        let _held = self.answer_guard()?;
        self.fs.read(&self.path(file))
    }

    fn replace(&self, file: crate::SimFile, bytes: &[u8]) -> io::Result<()> {
        let _held = self.answer_guard()?;
        let path = self.path(file);
        let temp = path.with_extension("tmp");
        let mut staging = self.fs.open(&temp, true)?;
        staging.set_len(0)?;
        staging.write_all(bytes)?;
        staging.sync()?;
        self.fs.rename(&temp, &path)?;
        self.fs.sync_dir(&self.root);
        Ok(())
    }

    fn append_synced(&self, bytes: &[u8]) -> io::Result<()> {
        let _held = self.answer_guard()?;
        let path = self.path(crate::SimFile::Tail);
        let mut file = self.fs.open(&path, false)?;
        file.offset = usize::try_from(self.fs.len(&path).ok_or(io::ErrorKind::NotFound)?)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        file.write_all(bytes)?;
        file.sync()
    }

    fn sync_directory(&self) -> io::Result<()> {
        let _held = self.answer_guard()?;
        self.fs.sync_dir(&self.root);
        Ok(())
    }
}

#[test]
fn crash_revokes_old_handles_and_loses_only_the_unpublished_rename() -> io::Result<()> {
    let fs = Arc::new(SimFs::default());
    let dir = Path::new("/db");
    let path = dir.join("checkpoint.bin");
    let temp = dir.join("checkpoint.tmp");
    let mut file = fs.open(&path, true)?;
    file.write_all(b"prior")?;
    file.sync()?;
    fs.sync_dir(dir);
    let mut staged = fs.open(&temp, true)?;
    staged.write_all(b"next")?;
    staged.sync()?;
    fs.interrupt_next_rename();
    assert!(fs.rename(&temp, &path).is_err());
    let replica = fs.fork_snapshot();
    fs.crash(0);
    assert!(file.require_live().is_err());
    assert_eq!(fs.read(&path)?, b"prior");
    assert_eq!(replica.read(&path)?, b"next");
    Ok(())
}
