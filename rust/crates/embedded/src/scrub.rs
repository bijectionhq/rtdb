//! Offline integrity checks for a quiescent directory.
//! The unkeyed inspection in `offline` only reads the directory.
//! Keyed checks use the normal authenticated readers on an isolated copy. Even takeover,
//! removal receipts and interrupted retirement can only touch the copy.
use std::{fs, io, path::Path};

use rtdb_storage_encoding::coord::TimedCut;

use crate::{EmbeddedConfig, EmbeddedDatabase, HostProjection, Linked, Registered, RegisteredOpening, Standalone, WhenAbsent};

pub(crate) mod offline;

fn copy_tree(source: &Path, target: &Path) -> io::Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let to = target.join(entry.file_name());
        if kind.is_dir() {
            fs::create_dir(&to)?;
            copy_tree(&entry.path(), &to)?;
        } else if kind.is_file() {
            fs::copy(entry.path(), to)?;
        } else {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected link or special file in a database"));
        }
    }
    Ok(())
}

fn inspect<T>(source: &Path, check: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
    if !source.symlink_metadata()?.is_dir() { return Err(io::ErrorKind::NotADirectory.into()); }
    let source = source.canonicalize()?;
    let parent = source.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let copy = tempfile::Builder::new().prefix(".rtdb-scrub-").tempdir_in(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(copy.path(), fs::Permissions::from_mode(0o700))?;
    }
    copy_tree(&source, copy.path())?;
    let checked = check(copy.path());
    copy.close()?;
    checked
}

impl EmbeddedDatabase {
    /// Authenticate and replay a closed database and report the recovered head.
    /// The caller must keep the source quiescent for the entire check.
    pub fn scrub(path: impl AsRef<Path>, mut config: EmbeddedConfig) -> io::Result<TimedCut> {
        config.when_absent = WhenAbsent::Refuse;
        inspect(path.as_ref(), |copy| {
            let writer = Standalone::open_local(copy, config).map_err(io::Error::other)?;
            writer.cut()
        })
    }
}

impl<P: HostProjection> Registered<P> {
    /// Check a quiescent registered site, including admission of the host projection.
    pub fn scrub(
        path: impl AsRef<Path>, id: [u8; 16], key: [u8; 32],
        now: impl Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync + 'static,
    ) -> io::Result<TimedCut> {
        inspect(path.as_ref(), |copy| {
            Self::open(copy, id, key, RegisteredOpening::Open, now)?.observe(|cut, _| cut)
        })
    }
}

impl Linked {
    /// Verify the entire roster and evidence of a quiescent family.
    pub fn scrub(
        path: impl AsRef<Path>, scope: [u8; 16], key: [u8; 32],
        now: impl Fn() -> rtdb_value::timestamp::Timestamp + Send + Sync + 'static,
    ) -> io::Result<()> {
        inspect(path.as_ref(), |copy| Self::open(copy, scope, key, now).map(drop))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrub_checks_the_key_and_leaves_the_original_image_untouched() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("db");
        let config = || EmbeddedConfig::new([1; 16], [2; 32]);
        let db = Standalone::open_local(&path, config()).map_err(io::Error::other)?;
        let head = db.cut()?;
        drop(db);
        let root = path.join("images/birth.root");
        let image = fs::read(&root)?;
        assert_eq!(EmbeddedDatabase::scrub(&path, config())?, head);
        assert!(EmbeddedDatabase::scrub(&path, EmbeddedConfig::new([1; 16], [3; 32])).is_err());
        assert_eq!(fs::read(&root)?, image);
        fs::write(&root, b"damaged")?;
        assert!(EmbeddedDatabase::scrub(&path, config()).is_err());
        assert_eq!(fs::read(&root)?, b"damaged");
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn scrub_rejects_links_before_replay() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("db");
        fs::create_dir(&path)?;
        std::os::unix::fs::symlink(tmp.path(), path.join("log"))?;
        assert_eq!(inspect(&path, |_| Ok(())).unwrap_err().kind(), io::ErrorKind::InvalidData);
        Ok(())
    }
}
