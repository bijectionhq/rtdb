//! Metadata written and synced on the staging inode before that inode becomes visible.

use std::{
    fs::{File, Metadata},
    io,
    path::Path,
};

use rtdb_blob::{
    BlobMeta, ObjectKey, Tag,
    error::{Error, Result},
};
use uuid::Uuid;

const GENERATION_BYTES: usize = 16;
const METADATA_BYTES: usize = GENERATION_BYTES + 32;
type RawMetadata = [u8; METADATA_BYTES];

pub(crate) fn tag(generation: Uuid) -> Tag {
    Tag(format!("fs:{generation}"))
}

pub(crate) fn write(file: &File, path: &Path, generation: Uuid, digest: [u8; 32]) -> Result<()> {
    let mut raw = [0; METADATA_BYTES];
    let (generation_bytes, digest_bytes) = raw.split_at_mut(GENERATION_BYTES);
    generation_bytes.copy_from_slice(generation.as_bytes());
    digest_bytes.copy_from_slice(&digest);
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
            let (generation_bytes, digest_bytes) = raw.split_at(GENERATION_BYTES);
            let (mut generation, mut digest) = ([0; GENERATION_BYTES], [0; 32]);
            generation.copy_from_slice(generation_bytes);
            digest.copy_from_slice(digest_bytes);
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
#[allow(unsafe_code)]
mod platform {
    use std::os::fd::AsRawFd;

    use super::*;
    const ATTRIBUTE: &std::ffi::CStr = c"user.rtdb.object";

    pub(super) fn write(file: &File, _path: &Path, raw: &RawMetadata) -> io::Result<()> {
        // SAFETY: the live descriptor owns the file and both pointers name initialized memory.
        let result = unsafe {
            #[cfg(target_os = "linux")]
            {
                libc::fsetxattr(
                    file.as_raw_fd(),
                    ATTRIBUTE.as_ptr(),
                    raw.as_ptr().cast(),
                    raw.len(),
                    libc::XATTR_CREATE,
                )
            }
            #[cfg(target_vendor = "apple")]
            {
                libc::fsetxattr(
                    file.as_raw_fd(),
                    ATTRIBUTE.as_ptr(),
                    raw.as_ptr().cast(),
                    raw.len(),
                    0,
                    libc::XATTR_CREATE,
                )
            }
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(super) fn read(file: &File, _path: &Path) -> io::Result<Option<RawMetadata>> {
        let mut raw = [0; METADATA_BYTES];
        // SAFETY: the live descriptor owns the file and the buffer is writable for its full length.
        let length = unsafe {
            #[cfg(target_os = "linux")]
            {
                libc::fgetxattr(
                    file.as_raw_fd(),
                    ATTRIBUTE.as_ptr(),
                    raw.as_mut_ptr().cast(),
                    raw.len(),
                )
            }
            #[cfg(target_vendor = "apple")]
            {
                libc::fgetxattr(
                    file.as_raw_fd(),
                    ATTRIBUTE.as_ptr(),
                    raw.as_mut_ptr().cast(),
                    raw.len(),
                    0,
                    0,
                )
            }
        };
        if length == -1 {
            let error = io::Error::last_os_error();
            #[cfg(target_os = "linux")]
            let missing = libc::ENODATA;
            #[cfg(target_vendor = "apple")]
            let missing = libc::ENOATTR;
            return if error.raw_os_error() == Some(missing) {
                Ok(None)
            } else {
                Err(error)
            };
        }
        if length as usize != raw.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid object metadata length",
            ));
        }
        Ok(Some(raw))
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
        let mut stream = match fs::File::open(stream(path)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let mut raw = [0; METADATA_BYTES];
        stream.read_exact(&mut raw)?;
        if stream.read(&mut [0])? != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid object metadata length",
            ));
        }
        Ok(Some(raw))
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
