use std::fs::File;
use std::path::Path;

use rtdb_types::store::{Error, Result};

/// How a durable write reaches storage on Apple platforms, where `fsync` stops at the drive's volatile write cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AppleSync {
    /// `F_FULLFSYNC`: the drive flushes its cache, so an acknowledged write survives power loss, as with the JDK's `force`.
    #[default]
    Full,
    /// `fsync` alone: faster, but the last acknowledged writes can be lost or reordered on power loss.
    Fsync,
}

impl AppleSync {
    /// Absent or blank keeps `Full`; trimmed, case-insensitive `full` or `fsync` selects a policy.
    /// - Errors: any other value, so that a typo cannot choose a durability policy.
    pub fn from_setting(setting: Option<&str>) -> rtdb_types::Result<Self> {
        match setting.map(str::trim) {
            None | Some("") => Ok(Self::Full),
            Some(value) if value.eq_ignore_ascii_case("full") => Ok(Self::Full),
            Some(value) if value.eq_ignore_ascii_case("fsync") => Ok(Self::Fsync),
            Some(_) => Err(rtdb_types::Anomaly::incorrect("rtdb.storage/apple-sync", "The Apple sync policy must be 'full' or 'fsync'")),
        }
    }
}

/// Flushes a file's data and metadata to stable storage, as the reference's `FileChannel.force(true)` does.
/// On Apple platforms that is `F_FULLFSYNC`, as the JDK issues there, unless `policy` is [`AppleSync::Fsync`];
/// where the filesystem or file type does not support `F_FULLFSYNC`, it falls back to `fsync` and reports that once per process.
pub fn sync_file(file: &File, policy: AppleSync) -> std::io::Result<()> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::fd::AsRawFd;
        if policy == AppleSync::Full {
            let Some(error) = unsupported_full_sync(file)? else { return Ok(()); };
            static REPORTED: std::sync::Once = std::sync::Once::new();
            REPORTED.call_once(|| tracing::warn!("RTDB durable writes fall back from F_FULLFSYNC to fsync where it is unsupported: {error}"));
        }
        // SAFETY: the descriptor is owned by `file`, which outlives the call.
        if unsafe { libc::fsync(file.as_raw_fd()) } == 0 { Ok(()) } else { Err(std::io::Error::last_os_error()) }
    }
    #[cfg(not(target_vendor = "apple"))]
    {
        let _ = policy;
        file.sync_all()
    }
}

#[cfg(target_vendor = "apple")]
pub fn unsupported_full_sync(file: &File) -> std::io::Result<Option<std::io::Error>> {
    use std::os::fd::AsRawFd;
    // SAFETY: the descriptor is owned by `file`, which outlives the call.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } != -1 { return Ok(None); }
    let error = std::io::Error::last_os_error();
    if matches!(error.raw_os_error(), Some(libc::ENOTSUP | libc::EINVAL | libc::ENOTTY)) {
        Ok(Some(error))
    } else {
        Err(error)
    }
}

/// Makes `file`'s writes reach stable storage no later than any write issued after this returns.
/// Under [`AppleSync::Full`] on Apple platforms that is `F_BARRIERFSYNC`, falling back to `F_FULLFSYNC` where unsupported;
/// elsewhere, and under [`AppleSync::Fsync`], it is the ordinary sync.
pub fn order_before_later_writes(file: &File, policy: AppleSync) -> std::io::Result<()> {
    #[cfg(target_vendor = "apple")]
    if policy == AppleSync::Full {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor is owned by `file`, which outlives the call.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_BARRIERFSYNC) } != -1 { return Ok(()); }
        let error = std::io::Error::last_os_error();
        if !matches!(error.raw_os_error(), Some(libc::ENOTSUP | libc::EINVAL | libc::ENOTTY)) { return Err(error); }
    }
    sync_file(file, policy)
}

/// Flushes the directory entries that publish or remove durable files.
pub fn sync_directory(path: &Path, policy: AppleSync) -> std::io::Result<()> {
    sync_file(&rtdb_store::open_for_sync(path)?, policy)
}

fn synchronize_directory(path: &Path, apple_sync: AppleSync) -> Result<()> {
    crate::storage::sync_directory(path, apple_sync).map_err(|error| Error::io(path, error))
}

pub fn sync_parents(path: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    let mut current = path.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
    loop {
        synchronize_directory(current, apple_sync)?;
        if current == root { return Ok(()); }
        current = current.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
    }
}

pub fn sync_publication_parents(path: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    #[cfg(target_vendor = "apple")]
    if apple_sync == AppleSync::Full && try_sync_publication_volume(path, root)? {
        return Ok(());
    }
    sync_parents(path, root, apple_sync)
}

#[cfg(target_vendor = "apple")]
fn try_sync_publication_volume(path: &Path, root: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let root_directory = rtdb_store::open_for_sync(root).map_err(|error| Error::io(root, error))?;
    let device = root_directory.metadata().map_err(|error| Error::io(root, error))?.dev();
    for parent in path.ancestors().skip(1).take_while(|parent| *parent != root) {
        let directory = rtdb_store::open_for_sync(parent).map_err(|error| Error::io(parent, error))?;
        if directory.metadata().map_err(|error| Error::io(parent, error))?.dev() != device {
            return Ok(false);
        }
        crate::storage::sync_file(&directory, AppleSync::Fsync).map_err(|error| Error::io(parent, error))?;
    }
    // F_FULLFSYNC flushes the device cache, including the preceding fsyncs on this device.
    Ok(unsupported_full_sync(&root_directory).map_err(|error| Error::io(root, error))?.is_none())
}

#[cfg(test)]
mod tests {
    use super::AppleSync;
    use std::io::Write;

    #[test]
    fn ordering_syncs_succeed_on_files_and_directories_under_each_policy() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = std::fs::File::create(directory.path().join("segment")).unwrap();
        file.write_all(b"segment").unwrap();
        let entries = rtdb_store::open_for_sync(directory.path()).unwrap();
        for policy in [AppleSync::Full, AppleSync::Fsync] {
            super::order_before_later_writes(&file, policy).unwrap();
            super::order_before_later_writes(&entries, policy).unwrap();
        }
    }

    #[test]
    fn files_and_directories_reach_stable_storage_under_each_policy() {
        let directory = tempfile::tempdir().unwrap();
        let mut file = std::fs::File::create(directory.path().join("log")).unwrap();
        file.write_all(b"durable").unwrap();
        for policy in [AppleSync::Full, AppleSync::Fsync] {
            super::sync_file(&file, policy).unwrap();
            super::sync_directory(directory.path(), policy).unwrap();
        }
    }

    #[test]
    fn only_a_known_setting_selects_apple_durability() {
        assert_eq!(AppleSync::default(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(None).unwrap(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(Some(" ")).unwrap(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(Some("Full")).unwrap(), AppleSync::Full);
        assert_eq!(AppleSync::from_setting(Some(" FSYNC ")).unwrap(), AppleSync::Fsync);
        assert_eq!(AppleSync::from_setting(Some("fsnyc")).unwrap_err().code, "rtdb.storage/apple-sync");
    }
}
