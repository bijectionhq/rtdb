use std::fs::File;
use std::path::Path;

use rtdb_blob::durable::{Barriers, SyncPolicy};
use rtdb_blob::Durability;
use rtdb_unit_contract::error::{Error, Result};

/// How a durable write reaches storage on Apple platforms, where `fsync` stops at the drive's volatile write cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AppleSync {
    /// `F_FULLFSYNC`: the drive flushes its cache, so an acknowledged write survives power loss.
    #[default]
    Full,
    /// `fsync` alone: faster, but the last acknowledged writes can be lost or reordered on power loss.
    Fsync,
}

impl AppleSync {
    /// Absent or blank keeps `Full`; trimmed, case-insensitive `full` or `fsync` selects a policy.
    /// - Errors: any other value, so that a typo cannot choose a durability policy.
    pub fn from_setting(setting: Option<&str>) -> rtdb_value::error::Result<Self> {
        match crate::settled::parse_sync_setting(setting.map(str::trim).map(str::as_bytes)) {
            Some(crate::settled::SyncChoice::Full) => Ok(Self::Full),
            Some(crate::settled::SyncChoice::Fsync) => Ok(Self::Fsync),
            None => Err(rtdb_value::error::Anomaly::from_code(
                crate::errors::APPLE_SYNC,
                "The Apple sync policy must be 'full' or 'fsync'",
            )),
        }
    }
}

/// Probes durability on `root` at open time and refuses if `AppleSync::Full` is demanded
/// on a medium that refuses `F_FULLFSYNC` (Pass L §3.1, invariant 18).
pub fn probe_full_sync(root: &Path, demanded: AppleSync) -> Result<Durability> {
    let probe = tempfile::NamedTempFile::new_in(root).map_err(|error| Error::io(root, error))?;
    #[cfg(target_vendor = "apple")]
    {
        if demanded == AppleSync::Full {
            let unsupported = unsupported_full_sync(probe.as_file()).map_err(|error| Error::io(root, error))?;
            crate::settled::probe_result(unsupported).map_err(|error| Error::probe_refused(
                "store-fs", format!("F_FULLFSYNC is unsupported at {}: {error}", root.display()),
            ))?;
            return Ok(Durability::FullSync { observed: "apple:F_FULLFSYNC".into() });
        }
        sync_file(probe.as_file(), AppleSync::Fsync).map_err(|error| Error::io(root, error))?;
        Ok(Durability::Fsync { observed: "apple:fsync".into() })
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        let _ = demanded;
        probe.as_file().sync_all().map_err(|error| Error::io(root, error))?;
        Ok(Durability::FullSync { observed: "posix:fsync".into() })
    }
}

#[cfg(test)]
thread_local! {
    static BARRIERS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The barriers that this thread has issued.
#[cfg(test)]
pub(crate) fn barriers() -> u64 { BARRIERS.get() }

#[cfg(test)]
pub(crate) struct NoLeaseBarrier(u64);

#[cfg(test)]
impl NoLeaseBarrier {
    pub(crate) fn start() -> Self { Self(BARRIERS.get()) }
}

#[cfg(test)]
impl Drop for NoLeaseBarrier {
    fn drop(&mut self) {
        assert_eq!(self.0, BARRIERS.get(), "lease write issued a durability barrier");
    }
}

impl From<AppleSync> for SyncPolicy {
    fn from(policy: AppleSync) -> Self {
        match policy {
            AppleSync::Full => Self::Full,
            AppleSync::Fsync => Self::Fsync,
        }
    }
}

/// Flushes a file's data and metadata to stable storage.
/// On Apple platforms under [`AppleSync::Full`], invokes `F_FULLFSYNC` and refuses if unsupported
/// rather than silently downgrading (Pass L invariant 18).
pub fn sync_file(file: &File, policy: AppleSync) -> std::io::Result<()> {
    #[cfg(test)]
    BARRIERS.set(BARRIERS.get() + 1);
    rtdb_blob::durable::sync_file(file, policy.into())
}

/// Files whose names are object keys under `root`. The directories of a key can be new, so the entry of each one up to
/// `root` is synced with the name.
pub(crate) struct Publication<'a> {
    pub(crate) root: &'a Path,
    pub(crate) apple_sync: AppleSync,
}

impl Barriers for Publication<'_> {
    fn sync_file(&self, file: &File) -> std::io::Result<()> {
        sync_file(file, self.apple_sync)
    }

    fn sync_entry(&self, live: &Path) -> std::io::Result<()> {
        sync_publication_parents(live, self.root, self.apple_sync).map_err(|error| match error {
            Error::Io { source, .. } => std::io::Error::new(source.kind(), source),
            error => std::io::Error::other(error),
        })
    }
}

#[cfg(target_vendor = "apple")]
pub fn unsupported_full_sync(file: &File) -> std::io::Result<Option<std::io::Error>> {
    #[cfg(test)]
    BARRIERS.set(BARRIERS.get() + 1);
    let Err(errno) = rustix::fs::fcntl_fullfsync(file) else {
        return Ok(None);
    };
    let error = std::io::Error::from(errno);
    if matches!(error.raw_os_error(), Some(libc::ENOTSUP | libc::EINVAL | libc::ENOTTY)) {
        Ok(Some(error))
    } else {
        Err(error)
    }
}

/// Flushes the directory entries that publish or remove durable files.
pub fn sync_directory(path: &Path, policy: AppleSync) -> std::io::Result<()> {
    sync_file(&crate::directory_io::open_for_sync(path)?, policy)
}

fn synchronize_directory(path: &Path, apple_sync: AppleSync) -> Result<()> {
    sync_directory(path, apple_sync).map_err(|error| Error::io(path, error))
}

fn sync_parents(mut current: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    loop {
        synchronize_directory(current, apple_sync)?;
        if current == root {
            return Ok(());
        }
        current = current.parent().ok_or_else(|| Error::InvalidKey(current.display().to_string()))?;
    }
}

/// Syncs the entry `path` in its directory, and the entries of the directories above it up to `root`.
pub fn sync_publication_parents(path: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    match path.parent() {
        Some(directory) if path != root => sync_entries(directory, root, apple_sync),
        _ => Err(Error::InvalidKey(path.display().to_string())),
    }
}

fn within_root(directory: &Path, root: &Path) -> bool {
    use std::path::Component;
    let normal = directory.strip_prefix(root).map(|relative| {
        relative.components().all(|part| matches!(part, Component::Normal(_)))
    });
    crate::settled::sync_scope(normal.ok())
}

/// Syncs the entries of `directory`, and those of the directories above it up to `root`.
pub(crate) fn sync_entries(directory: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    #[cfg(test)]
    BARRIERS.set(BARRIERS.get() + 1);
    if !within_root(directory, root) {
        return Err(Error::InvalidKey(directory.display().to_string()));
    }
    #[cfg(target_vendor = "apple")]
    if apple_sync == AppleSync::Full && try_sync_publication_volume(directory, root)? {
        return Ok(());
    }
    sync_parents(directory, root, apple_sync)
}

#[cfg(target_vendor = "apple")]
fn try_sync_publication_volume(directory: &Path, root: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let open = |path: &Path| crate::directory_io::open_for_sync(path).map_err(|error| Error::io(path, error));
    // A read may be confirming an absent name whose entire directory is
    // missing. Discover that at the leaf before opening the volume root.
    let mut leaf = (directory != root).then(|| open(directory)).transpose()?;
    let root_directory = open(root)?;
    let device = root_directory.metadata().map_err(|error| Error::io(root, error))?.dev();
    for parent in directory.ancestors().take_while(|parent| *parent != root) {
        let directory = match leaf.take() { Some(file) => file, None => open(parent)? };
        if directory.metadata().map_err(|error| Error::io(parent, error))?.dev() != device {
            return Ok(false);
        }
        sync_file(&directory, AppleSync::Fsync).map_err(|error| Error::io(parent, error))?;
    }
    // F_FULLFSYNC flushes the device cache, including the preceding fsyncs on this device.
    Ok(unsupported_full_sync(&root_directory).map_err(|error| Error::io(root, error))?.is_none())
}

#[cfg(test)]
mod tests {
    use super::AppleSync;

    #[test]
    fn probe_full_sync_succeeds_on_local_tempdir() {
        let directory = tempfile::tempdir().unwrap();
        for policy in [AppleSync::Full, AppleSync::Fsync] {
            let durability = super::probe_full_sync(directory.path(), policy).unwrap();
            if cfg!(target_vendor = "apple") && policy == AppleSync::Fsync {
                assert!(matches!(durability, rtdb_blob::Durability::Fsync { .. }));
            } else {
                assert!(matches!(durability, rtdb_blob::Durability::FullSync { .. }));
            }
        }
    }

    #[test]
    fn publication_sync_refuses_paths_outside_the_root() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("root");
        let unrelated = directory.path().join("other/file");
        let escaped = root.join("../other/file");
        for path in [unrelated, escaped, root.clone()] {
            assert!(matches!(
                super::sync_publication_parents(&path, &root, AppleSync::Full),
                Err(rtdb_unit_contract::Error::InvalidKey(_))
            ));
        }
    }

    #[cfg(target_vendor = "apple")]
    #[test]
    fn full_sync_reports_a_missing_leaf_and_flushes_the_path_after_creation() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let leaf = root.join("first/second");
        assert!(matches!(super::sync_entries(&leaf, root, AppleSync::Full),
            Err(rtdb_unit_contract::Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound));
        std::fs::create_dir_all(&leaf).unwrap();
        super::sync_entries(&leaf, root, AppleSync::Full).unwrap();
        super::sync_entries(root, root, AppleSync::Full).unwrap();
    }

    #[test]
    fn only_a_known_setting_selects_apple_durability() {
        assert_eq!(AppleSync::default(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(None).unwrap(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(Some(" ")).unwrap(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(Some("Full")).unwrap(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(Some(" FSYNC ")).unwrap(), AppleSync::Fsync);
        assert_eq!(AppleSync::from_setting(Some("fsnyc")).unwrap_err().code.name, "rtdb.storage/apple-sync");
    }
}
