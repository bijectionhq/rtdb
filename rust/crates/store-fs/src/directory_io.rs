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
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(Error::io(&path, error)),
        };
        let kind = metadata.file_type();
        match inspect_path_step(kind.is_symlink(), kind.is_dir(), segments.peek().is_some()) {
            ReadPathStep::Reject => return Err(Error::InvalidKey(prefix.to_string())),
            ReadPathStep::Descend => {}
            ReadPathStep::Found => return Ok(Some((path, kind))),
        }
    }
    Ok(None)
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
