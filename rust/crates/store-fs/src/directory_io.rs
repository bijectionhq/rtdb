use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Weak;

use rtdb_unit_contract::error::{Error, Result};

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
use std::{fs, path::PathBuf};
#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
use rtdb_unit_contract::ObjectKey;
#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
use crate::settled::{ReadPathStep, inspect_path_step};

/// Join one validated relative name without growing an initial copy of the root.
pub(crate) fn object_path(root: &Path, name: &str) -> std::path::PathBuf {
    let capacity = root.as_os_str().len().saturating_add(1).saturating_add(name.len());
    let mut path = std::path::PathBuf::with_capacity(capacity);
    path.push(root);
    path.push(name);
    path
}

pub(crate) fn optional_path<T>(path: &Path, result: io::Result<T>) -> Result<Option<T>> {
    crate::bucket::if_present(result).map_err(|error| Error::io(path, error))
}

pub(super) fn require_read_caller(caller: &Weak<()>) -> Result<()> {
    if caller.strong_count() == 0 {
        return Err(Error::Closed("filesystem read has no caller".into()));
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
pub(super) fn inspect_read_path(
    root: &Path, prefix: &ObjectKey, caller: &Weak<()>,
) -> Result<Option<(PathBuf, fs::FileType)>> {
    let mut path = root.to_path_buf();
    let mut segments = prefix.as_str().split('/').peekable();
    while let Some(segment) = segments.next() {
        path.push(segment);
        require_read_caller(caller)?;
        let Some(metadata) = optional_path(&path, fs::symlink_metadata(&path))? else { return Ok(None) };
        let kind = metadata.file_type();
        if path_found(kind, segments.peek().is_some(), prefix)? {
            return Ok(Some((path, kind)));
        }
    }
    Ok(None)
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
fn path_found(kind: fs::FileType, more: bool, prefix: &ObjectKey) -> Result<bool> {
    match inspect_path_step(kind.is_symlink(), kind.is_dir(), more) {
        ReadPathStep::Reject => Err(Error::InvalidKey(prefix.to_string())),
        ReadPathStep::Descend => Ok(false),
        ReadPathStep::Found => Ok(true),
    }
}

/// Opens a directory for flushing its namespace updates.
pub fn open_for_sync(path: &Path) -> io::Result<File> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;

        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        // A Windows directory handle requires backup semantics to open.
        // Flushing the handle requires write access.
        let directory = File::options()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        let kind = directory.metadata()?.file_type();
        if !crate::settled::is_sync_dir_valid(kind.is_dir(), kind.is_symlink()) {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                "expected a directory for flushing",
            ));
        }
        Ok(directory)
    }
    #[cfg(not(windows))]
    {
        File::open(path)
    }
}
