//! File publication on the caller's task. Only a flushed file can acquire a live name.
//! A failure settling that name is distinguishable from a failed rename or hard link.

use std::{
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncPolicy {
    #[default]
    Full,
    Fsync,
}

pub fn sync_file(file: &File, policy: SyncPolicy) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    if policy == SyncPolicy::Fsync {
        return rustix::fs::fsync(file).map_err(Into::into);
    }
    #[cfg(not(target_vendor = "apple"))]
    let _ = policy;
    file.sync_all()
}

pub fn sync_directory(path: &Path, policy: SyncPolicy) -> io::Result<()> {
    #[cfg(windows)]
    let directory = {
        use std::os::windows::fs::OpenOptionsExt;
        // BACKUP_SEMANTICS opens directories. OPEN_REPARSE_POINT avoids following links.
        let directory = File::options().write(true).custom_flags(0x0200_0000 | 0x0020_0000).open(path)?;
        if !directory.metadata()?.file_type().is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        directory
    };
    #[cfg(not(windows))]
    let directory = File::open(path)?;
    sync_file(&directory, policy)
}

pub fn sync_entry(path: &Path, policy: SyncPolicy) -> io::Result<()> {
    let directory = path.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."));
    sync_directory(directory, policy)
}

/// Object stores can also require the newly created ancestor directories to be flushed.
pub trait Barriers {
    fn sync_file(&self, file: &File) -> io::Result<()>;
    fn sync_entry(&self, path: &Path) -> io::Result<()>;
}

impl Barriers for SyncPolicy {
    fn sync_file(&self, file: &File) -> io::Result<()> { sync_file(file, *self) }
    fn sync_entry(&self, path: &Path) -> io::Result<()> { sync_entry(path, *self) }
}

pub struct Written<B> {
    file: File,
    staged: PathBuf,
    target: Published<B>,
}

pub struct Synced<B> {
    staged: PathBuf,
    target: Published<B>,
}

#[must_use = "the directory entry still needs to be flushed"]
pub struct Published<B> {
    barriers: B,
    live: PathBuf,
}

impl SyncPolicy {
    pub fn create(self, options: &OpenOptions, staged: impl Into<PathBuf>, live: impl Into<PathBuf>) -> io::Result<Written<Self>> {
        let staged = staged.into();
        let file = options.open(&staged)?;
        Ok(Written::opened(self, staged, live, file))
    }
}

impl<B: Barriers> Written<B> {
    pub fn opened(barriers: B, staged: impl Into<PathBuf>, live: impl Into<PathBuf>, file: File) -> Self {
        Self { file, staged: staged.into(), target: Published { barriers, live: live.into() } }
    }

    pub fn file(&mut self) -> &mut File { &mut self.file }

    pub fn sync(self) -> io::Result<Synced<B>> {
        self.target.barriers.sync_file(&self.file)?;
        Ok(Synced { staged: self.staged, target: self.target })
    }
}

impl<B> Synced<B> {
    pub fn publish(self) -> io::Result<Published<B>> {
        fs::rename(self.staged, &self.target.live)?;
        Ok(self.target)
    }

    /// The caller retains the staging name even if the destination was already occupied.
    pub fn publish_new(self) -> io::Result<Option<Published<B>>> {
        match fs::hard_link(self.staged, &self.target.live) {
            Ok(()) => Ok(Some(self.target)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl<B: Barriers> Published<B> {
    pub fn settle(self) -> io::Result<()> { self.barriers.sync_entry(&self.live) }
}
