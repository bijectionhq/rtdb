//! Metadata written and synced on the staging inode before that inode becomes visible.

use std::{
    fs::{File, Metadata},
    io,
    path::Path,
};

use rtdb_blob::{BlobMeta, Tag};
use rtdb_unit_contract::{ObjectKey, error::{Error, Result}};
use uuid::Uuid;

use crate::settled::{METADATA_BYTES, is_xattr_length_valid, pack_object_metadata, unpack_object_metadata};

type RawMetadata = [u8; METADATA_BYTES];

#[cfg(any(target_os = "linux", target_vendor = "apple", windows))]
fn checked_metadata(raw: RawMetadata, exact: bool) -> io::Result<Option<RawMetadata>> {
    crate::settled::metadata_extent(raw, exact).map(Some)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid object metadata length"))
}

pub(crate) fn tag(generation: Uuid) -> Tag {
    Tag(format!("fs:{generation}"))
}

pub(crate) fn write(file: &File, path: &Path, generation: Uuid, digest: [u8; 32]) -> Result<()> {
    let raw = pack_object_metadata(generation.as_bytes(), &digest);
    platform::write(file, path, &raw).map_err(|error| Error::io(path, error))
}

pub(crate) fn read(file: &File, path: &Path, key: &ObjectKey) -> Result<BlobMeta> {
    let metadata = file.metadata().map_err(|error| Error::io(path, error))?;
    if !metadata.is_file() {
        return Err(Error::InvalidKey(key.to_string()));
    }
    let raw = platform::read(file, path).map_err(|error| Error::io(path, error))?;
    let (tag, sha256) = match raw {
        Some(raw) => {
            let (generation, digest) = unpack_object_metadata(&raw);
            (tag(Uuid::from_bytes(generation)), Some(digest))
        }
        None => (existing_file_tag(&metadata, path)?, None),
    };
    Ok(BlobMeta {
        key: key.clone(),
        size: metadata.len(),
        tag,
        sha256,
        version: None,
    })
}

// A file written before generation metadata was introduced grants authority over that
// observed filesystem revision only. Every subsequent publication carries a fresh UUID.
fn existing_file_tag(metadata: &Metadata, path: &Path) -> Result<Tag> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = path;
        Ok(Tag(format!(
            "fs-inode:{}:{}:{}:{}:{}:{}:{}",
            metadata.dev(),
            metadata.ino(),
            metadata.ctime(),
            metadata.ctime_nsec(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.len(),
        )))
    }
    #[cfg(not(unix))]
    {
        let created = metadata.created().map_err(|error| Error::io(path, error))?;
        let modified = metadata
            .modified()
            .map_err(|error| Error::io(path, error))?;
        Ok(Tag(format!(
            "fs-file:{created:?}:{modified:?}:{}",
            metadata.len()
        )))
    }
}

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
mod platform {
    use rustix::fs::{XattrFlags, fgetxattr, fsetxattr};

    use super::*;
    const ATTRIBUTE: &std::ffi::CStr = c"user.rtdb.object";

    pub(super) fn write(file: &File, _path: &Path, raw: &RawMetadata) -> io::Result<()> {
        fsetxattr(file, ATTRIBUTE, raw, XattrFlags::CREATE).map_err(Into::into)
    }

    pub(super) fn read(file: &File, _path: &Path) -> io::Result<Option<RawMetadata>> {
        let mut raw = [0; METADATA_BYTES];
        let result = fgetxattr(file, ATTRIBUTE, raw.as_mut_slice());
        #[cfg(target_os = "linux")]
        let absent = libc::ENODATA;
        #[cfg(target_vendor = "apple")]
        let absent = libc::ENOATTR;
        let missing = result.as_ref().is_err_and(|error| error.raw_os_error() == absent);
        let Some(length) = crate::bucket_step::optional(result, missing)? else { return Ok(None) };
        checked_metadata(raw, is_xattr_length_valid(length as isize))
    }

    #[cfg(test)]
    #[test]
    fn metadata_is_create_only_and_bound_to_the_open_inode() {
        let disk = tempfile::tempdir().unwrap();
        let path = disk.path().join("object");
        let file = File::create_new(&path).unwrap();
        assert_eq!(read(&file, &path).unwrap(), None);
        write(&file, &path, &[7; METADATA_BYTES]).unwrap();
        let error = write(&file, &path, &[9; METADATA_BYTES]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        std::fs::rename(&path, disk.path().join("original")).unwrap();
        let replacement = File::create_new(&path).unwrap();
        assert_eq!(read(&file, &path).unwrap(), Some([7; METADATA_BYTES]));
        assert_eq!(read(&replacement, &path).unwrap(), None);
        fsetxattr(&replacement, ATTRIBUTE, &[1], XattrFlags::CREATE).unwrap();
        assert_eq!(read(&replacement, &path).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
}

#[cfg(windows)]
mod platform {
    use super::*;
    use std::{
        fs,
        io::{Read, Write},
        path::PathBuf,
    };

    fn stream(path: &Path) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push(":rtdb.object");
        name.into()
    }

    pub(super) fn write(_file: &File, path: &Path, raw: &RawMetadata) -> io::Result<()> {
        let mut stream = File::options()
            .write(true)
            .create_new(true)
            .open(stream(path))?;
        stream.write_all(raw)?;
        stream.sync_all()
    }

    pub(super) fn read(_file: &File, path: &Path) -> io::Result<Option<RawMetadata>> {
        let Some(mut stream) = crate::bucket::if_present(fs::File::open(stream(path)))? else { return Ok(None) };
        let mut raw = [0; METADATA_BYTES];
        stream.read_exact(&mut raw)?;
        checked_metadata(raw, stream.read(&mut [0])? == 0)
    }
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
mod platform {
    use super::*;
    pub(super) fn write(_file: &File, _path: &Path, _raw: &RawMetadata) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "persistent object metadata is unsupported",
        ))
    }

    pub(super) fn read(_file: &File, _path: &Path) -> io::Result<Option<RawMetadata>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "persistent object metadata is unsupported",
        ))
    }
}
