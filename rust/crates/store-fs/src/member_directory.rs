//! Directory cursors for direct-member listing.
//! Native directory handles anchor a census through its final page.

use std::{ffi::OsString, path::Path, sync::Weak};

use rtdb_blob::{ObjectKey, error::Result};

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
mod platform {
    use std::{
        ffi::{CStr, CString},
        fs::{File, OpenOptions},
        io,
        mem::MaybeUninit,
        os::{
            fd::{AsRawFd, IntoRawFd},
            unix::{
                ffi::OsStringExt,
                fs::{MetadataExt, OpenOptionsExt},
            },
        },
        ptr::NonNull,
    };

    use rtdb_blob::error::Error;
    use rustix::fs::{Mode, OFlags, openat};

    use super::*;
    use crate::{
        blob_store::require_read_caller,
        settled::{directory_read, regular_hint},
    };

    pub(crate) struct Directory {
        stream: NonNull<libc::DIR>,
        identity: (u64, u64),
    }

    // SAFETY: the cursor owns the stream and can move to a provider worker. Every
    // enumeration call requires exclusive access and the cursor cannot be cloned.
    #[allow(unsafe_code)]
    unsafe impl Send for Directory {}

    impl Drop for Directory {
        #[allow(unsafe_code)]
        fn drop(&mut self) {
            // SAFETY: fdopendir transferred the descriptor to this owned stream.
            unsafe {
                libc::closedir(self.stream.as_ptr());
            }
        }
    }

    pub(crate) struct Entry {
        name: CString,
        kind: libc::c_uint,
    }

    impl Directory {
        #[allow(unsafe_code)]
        pub(crate) fn open(
            root: &Path,
            prefix: &ObjectKey,
            caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            let Some(file) = open_directory(root, prefix.as_str(), caller)? else {
                return Ok(None);
            };
            let path = root.join(prefix.as_str());
            require_read_caller(caller)?;
            let identity = identity(&file).map_err(|error| Error::io(&path, error))?;
            require_read_caller(caller)?;
            // SAFETY: the live descriptor names an open directory. fdopendir owns it only on success.
            let stream = unsafe { libc::fdopendir(file.as_raw_fd()) };
            let Some(stream) = NonNull::new(stream) else {
                return Err(Error::io(&path, io::Error::last_os_error()));
            };
            let _ = file.into_raw_fd();
            Ok(Some(Self { stream, identity }))
        }

        #[allow(unsafe_code)]
        pub(crate) fn next(
            &mut self,
            caller: &Weak<()>,
        ) -> std::result::Result<Option<Entry>, io::Error> {
            loop {
                if caller.strong_count() == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "The directory read has no caller",
                    ));
                }
                // SAFETY: errno is local to this worker thread, and the stream is exclusively borrowed.
                let (entry, error) = unsafe {
                    #[cfg(target_os = "linux")]
                    let errno = libc::__errno_location();
                    #[cfg(target_vendor = "apple")]
                    let errno = libc::__error();
                    *errno = 0;
                    let entry = libc::readdir(self.stream.as_ptr());
                    (entry, *errno)
                };
                let Some(entry) = directory_read(NonNull::new(entry), error)
                    .map_err(io::Error::from_raw_os_error)?
                else {
                    return Ok(None);
                };
                let entry = entry.as_ptr();
                // SAFETY: readdir supplies d_type and a NUL-terminated name until the next
                // read on this exclusive stream. The record may be shorter than libc::dirent,
                // so project the fields without borrowing the struct or the entire d_name array.
                let (kind, name) = unsafe {
                    let start = (&raw const (*entry).d_name).cast::<libc::c_char>();
                    ((*entry).d_type, CStr::from_ptr(start))
                };
                if crate::settled::is_dot_entry(name.to_bytes()) {
                    continue;
                }
                return Ok(Some(Entry {
                    name: name.to_owned(),
                    kind: kind.into(),
                }));
            }
        }

        #[allow(unsafe_code)]
        pub(crate) fn is_regular(&self, entry: &Entry) -> io::Result<bool> {
            if let Some(regular) = regular_hint(entry.kind, libc::DT_UNKNOWN.into(), libc::DT_REG.into()) {
                return Ok(regular);
            }
            let mut stat = MaybeUninit::<libc::stat>::uninit();
            // SAFETY: the stream owns its descriptor, entry.name is a C string, and stat is writable.
            let result = unsafe {
                libc::fstatat(
                    libc::dirfd(self.stream.as_ptr()),
                    entry.name.as_ptr(),
                    stat.as_mut_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
            if result != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: fstatat succeeded and initialized st_mode. Read only that field.
            let mode = unsafe { (*stat.as_ptr()).st_mode };
            Ok(mode & libc::S_IFMT == libc::S_IFREG)
        }

        pub(crate) fn certifies_complete(
            &self,
            root: &Path,
            prefix: &ObjectKey,
            caller: &Weak<()>,
        ) -> bool {
            same_directory(root, prefix.as_str(), self.identity, caller).unwrap_or(false)
        }
    }

    impl Entry {
        pub(crate) fn name(&self) -> OsString {
            OsString::from_vec(self.name.to_bytes().to_vec())
        }
    }

    fn identity(file: &File) -> io::Result<(u64, u64)> {
        let metadata = file.metadata()?;
        Ok((metadata.dev(), metadata.ino()))
    }

    pub(crate) struct PinnedDirectory(File);

    impl PinnedDirectory {
        pub(crate) fn open(
            root: &Path,
            prefix: &str,
            caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            Ok(open_directory(root, prefix, caller)?.map(Self))
        }

        pub(crate) fn open_child(
            &self,
            component: &str,
            path: &Path,
            caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            Ok(open_at(&self.0, component, path, OFlags::DIRECTORY, caller)?.map(Self))
        }

        pub(crate) fn open_regular(
            &self,
            _root: &Path,
            _key: &ObjectKey,
            component: &str,
            path: &Path,
            caller: &Weak<()>,
        ) -> Result<Option<File>> {
            open_at(&self.0, component, path, OFlags::NONBLOCK, caller)
        }
    }

    pub(crate) fn open_regular(
        root: &Path,
        key: &ObjectKey,
        caller: &Weak<()>,
    ) -> Result<Option<File>> {
        let (prefix, name) = key.as_str().rsplit_once('/').unwrap_or(("", key.as_str()));
        let Some(directory) = open_directory(root, prefix, caller)? else {
            return Ok(None);
        };
        let path = root.join(key.as_str());
        let result = open_at(&directory, name, &path, OFlags::NONBLOCK, caller)?;
        require_read_caller(caller)?;
        let held = identity(&directory).map_err(|error| Error::io(&path, error))?;
        if !same_directory(root, prefix, held, caller)? {
            return Err(Error::InvalidKey(key.to_string()));
        }
        Ok(result)
    }

    fn same_directory(root: &Path, prefix: &str, expected: (u64, u64), caller: &Weak<()>) -> Result<bool> {
        let Some(current) = open_directory(root, prefix, caller)? else { return Ok(false); };
        require_read_caller(caller)?;
        let observed = identity(&current).map_err(|error| Error::io(root.join(prefix), error))?;
        Ok(crate::settled::is_same_identity(expected, observed))
    }

    fn open_directory(root: &Path, prefix: &str, caller: &Weak<()>) -> Result<Option<File>> {
        walk_directory(root, prefix, caller)?.confirm(root, prefix, caller)
    }

    enum DirectoryPath<'a> {
        Open(File),
        Missing { parent: File, suffix: &'a str },
    }

    impl DirectoryPath<'_> {
        fn confirm(self, root: &Path, prefix: &str, caller: &Weak<()>) -> Result<Option<File>> {
            let (parent, suffix) = match self {
                Self::Open(file) => return Ok(Some(file)),
                Self::Missing { parent, suffix } => (parent, suffix),
            };
            let path = root.join(prefix);
            if let DirectoryPath::Missing {
                parent: current,
                suffix: missing,
            } = walk_directory(root, prefix, caller)?
                && suffix == missing
            {
                require_read_caller(caller)?;
                let expected = identity(&parent).map_err(|error| Error::io(&path, error))?;
                require_read_caller(caller)?;
                let observed = identity(&current).map_err(|error| Error::io(&path, error))?;
                if crate::settled::is_same_identity(expected, observed) {
                    return Ok(None);
                }
            }
            Err(Error::InvalidKey(path.display().to_string()))
        }
    }

    fn walk_directory<'a>(
        root: &Path,
        prefix: &'a str,
        caller: &Weak<()>,
    ) -> Result<DirectoryPath<'a>> {
        require_read_caller(caller)?;
        let mut directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(root)
            .map_err(|error| Error::io(root, error))?;
        let mut path = root.to_path_buf();
        let mut suffix = prefix;
        while !suffix.is_empty() {
            let (component, remaining) = suffix.split_once('/').unwrap_or((suffix, ""));
            path.push(component);
            let Some(child) = open_at(&directory, component, &path, OFlags::DIRECTORY, caller)?
            else {
                return Ok(DirectoryPath::Missing {
                    parent: directory,
                    suffix,
                });
            };
            directory = child;
            suffix = remaining;
        }
        Ok(DirectoryPath::Open(directory))
    }

    fn open_at(
        parent: &File,
        component: &str,
        path: &Path,
        flags: OFlags,
        caller: &Weak<()>,
    ) -> Result<Option<File>> {
        let name =
            CString::new(component).map_err(|_| Error::InvalidKey(path.display().to_string()))?;
        require_read_caller(caller)?;
        let flags = flags | OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        match openat(parent, name.as_c_str(), flags, Mode::empty()) {
            Ok(fd) => Ok(Some(File::from(fd))),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(error) => Err(Error::io(path, io::Error::from(error))),
        }
    }

    #[cfg(test)]
    #[test]
    fn directory_entries_keep_their_names_after_the_stream_closes() {
        use std::{fs, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let prefix = ObjectKey::new("members").unwrap();
        let path = disk.path().join(prefix.as_str());
        fs::create_dir(&path).unwrap();
        let long = "z".repeat(240);
        fs::write(path.join("a"), b"").unwrap();
        fs::create_dir(path.join(&long)).unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let mut directory = Directory::open(disk.path(), &prefix, &caller).unwrap().unwrap();
        let first = directory.next(&caller).unwrap().unwrap();
        let second = directory.next(&caller).unwrap().unwrap();
        assert!(directory.next(&caller).unwrap().is_none());
        let mut entries = [first, second];
        entries.sort_by_key(Entry::name);
        assert!(directory.is_regular(&entries[0]).unwrap());
        assert!(!directory.is_regular(&entries[1]).unwrap());
        drop(directory);
        assert_eq!(entries[0].name(), OsString::from("a"));
        assert_eq!(entries[1].name(), OsString::from(long));
    }

    #[cfg(test)]
    #[test]
    fn only_a_null_directory_entry_with_clear_errno_means_eof() {
        assert_eq!(directory_read(Some(7), libc::EIO), Ok(Some(7)));
        assert_eq!(directory_read::<u8>(None, 0), Ok(None));
        assert_eq!(directory_read::<u8>(None, libc::EIO), Err(libc::EIO));
    }

    #[cfg(test)]
    #[test]
    fn only_an_unknown_directory_type_needs_a_lookup() {
        let hint = |kind| regular_hint(kind, libc::DT_UNKNOWN.into(), libc::DT_REG.into());
        assert_eq!(hint(libc::DT_UNKNOWN.into()), None);
        assert_eq!(hint(libc::DT_REG.into()), Some(true));
        assert_eq!(hint(libc::DT_LNK.into()), Some(false));
        assert_eq!(hint(libc::DT_DIR.into()), Some(false));
    }

    #[cfg(test)]
    #[test]
    fn component_opens_distinguish_missing_names_from_symlinks() {
        use std::{fs, os::unix::fs::symlink, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        fs::create_dir(root.join("members")).unwrap();
        fs::write(root.join("members/data"), b"content").unwrap();
        symlink("members", root.join("alias")).unwrap();
        symlink("data", root.join("members/link")).unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let open = |name| open_regular(root, &ObjectKey::new(name).unwrap(), &caller);
        assert!(open("members/data").unwrap().is_some());
        assert!(open("members/missing").unwrap().is_none());
        assert!(open("alias/data").is_err());
        assert!(open("members/link").is_err());
    }

    #[cfg(test)]
    #[test]
    fn a_missing_child_of_a_replaced_parent_cannot_certify_absence() {
        use std::{fs, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        fs::create_dir_all(root.join("registers/members")).unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let prefix = "registers/members/pool";
        let first = walk_directory(root, prefix, &caller).unwrap();
        let second = walk_directory(root, prefix, &caller).unwrap();
        assert!(matches!(first, DirectoryPath::Missing { .. }));
        fs::rename(root.join("registers/members"), root.join("old")).unwrap();
        fs::create_dir(root.join("registers/members")).unwrap();
        assert!(first.confirm(root, prefix, &caller).is_err());
        fs::create_dir(root.join(prefix)).unwrap();
        assert!(second.confirm(root, prefix, &caller).is_err());
        assert!(open_directory(root, prefix, &caller).unwrap().is_some());
        assert!(
            open_directory(root, "registers/members/absent", &caller)
                .unwrap()
                .is_none()
        );
    }
}

#[cfg(windows)]
mod platform {
    use std::{
        fs::{self, File, OpenOptions},
        io,
        os::windows::fs::{MetadataExt, OpenOptionsExt},
    };

    use rtdb_blob::error::Error;

    use super::*;
    use crate::blob_store::require_read_caller;

    const FILE_SHARE_READ: u32 = 0x0000_0001;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;

    pub(crate) struct Directory {
        entries: fs::ReadDir,
        _directory_leases: Vec<File>,
    }

    pub(crate) struct Entry(fs::DirEntry);

    impl Directory {
        pub(crate) fn open(
            root: &Path,
            prefix: &ObjectKey,
            caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            let Some(directory_leases) = lock_directories(root, prefix.as_str(), caller)? else {
                return Ok(None);
            };
            let path = root.join(prefix.as_str());
            require_read_caller(caller)?;
            let entries = fs::read_dir(&path).map_err(|error| Error::io(&path, error))?;
            Ok(Some(Self {
                entries,
                _directory_leases: directory_leases,
            }))
        }

        pub(crate) fn next(&mut self, _: &Weak<()>) -> io::Result<Option<Entry>> {
            self.entries
                .next()
                .transpose()
                .map(|entry| entry.map(Entry))
        }

        pub(crate) fn is_regular(&self, entry: &Entry) -> io::Result<bool> {
            let metadata = entry.0.metadata()?;
            Ok(crate::settled::is_plain_windows_entry(
                metadata.is_file(),
                metadata.file_attributes(),
                FILE_ATTRIBUTE_REPARSE_POINT,
            ))
        }

        pub(crate) fn certifies_complete(
            &self,
            _: &Path,
            _: &ObjectKey,
            caller: &Weak<()>,
        ) -> bool {
            require_read_caller(caller).is_ok()
        }
    }

    impl Entry {
        pub(crate) fn name(&self) -> OsString {
            self.0.file_name()
        }
    }

    pub(crate) fn open_regular(
        root: &Path,
        key: &ObjectKey,
        caller: &Weak<()>,
    ) -> Result<Option<File>> {
        let prefix = key
            .as_str()
            .rsplit_once('/')
            .map_or("", |(parent, _)| parent);
        let Some(_directory_leases) = lock_directories(root, prefix, caller)? else {
            return Ok(None);
        };
        let path = root.join(key.as_str());
        require_read_caller(caller)?;
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(Error::io(&path, error)),
        };
        require_read_caller(caller)?;
        let metadata = file.metadata().map_err(|error| Error::io(&path, error))?;
        if !crate::settled::is_plain_windows_entry(
            metadata.is_file(),
            metadata.file_attributes(),
            FILE_ATTRIBUTE_REPARSE_POINT,
        ) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        Ok(Some(file))
    }

    pub(crate) struct PinnedDirectory;

    impl PinnedDirectory {
        pub(crate) fn open(
            _root: &Path,
            _prefix: &str,
            _caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            Ok(Some(Self))
        }

        pub(crate) fn open_child(
            &self,
            _component: &str,
            _path: &Path,
            _caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            Ok(Some(Self))
        }

        pub(crate) fn open_regular(
            &self,
            root: &Path,
            key: &ObjectKey,
            _component: &str,
            _path: &Path,
            caller: &Weak<()>,
        ) -> Result<Option<File>> {
            open_regular(root, key, caller)
        }
    }

    fn open_locked_directory(path: &Path, is_root: bool, caller: &Weak<()>) -> Result<Option<File>> {
        require_read_caller(caller)?;
        // While held, these handles deny write and delete access to the
        // directory objects themselves, including renames and reparse changes.
        let opened = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path);
        let directory = match opened {
            Ok(directory) => directory,
            Err(error) if !is_root && error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(Error::io(path, error)),
        };
        require_read_caller(caller)?;
        let metadata = directory.metadata().map_err(|error| Error::io(path, error))?;
        if !crate::settled::is_plain_windows_entry(
            metadata.is_dir(),
            metadata.file_attributes(),
            FILE_ATTRIBUTE_REPARSE_POINT,
        ) {
            return Err(Error::InvalidKey(path.display().to_string()));
        }
        Ok(Some(directory))
    }

    fn lock_directories(root: &Path, prefix: &str, caller: &Weak<()>) -> Result<Option<Vec<File>>> {
        let mut path = root.to_path_buf();
        let mut directories = Vec::new();
        let components =
            std::iter::once("").chain(prefix.split('/').filter(|component| !component.is_empty()));
        for component in components {
            if !component.is_empty() {
                path.push(component);
            }
            let Some(directory) = open_locked_directory(&path, component.is_empty(), caller)? else {
                return Ok(None);
            };
            directories.push(directory);
        }
        Ok(Some(directories))
    }
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
mod platform {
    use std::{fs, io};

    use rtdb_blob::error::Error;

    use super::*;
    use crate::blob_store::{inspect_read_path, require_read_caller};

    pub(crate) struct Directory(fs::ReadDir);
    pub(crate) struct Entry(fs::DirEntry);

    impl Directory {
        pub(crate) fn open(
            root: &Path,
            prefix: &ObjectKey,
            caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            let Some((path, kind)) = inspect_read_path(root, prefix, caller)? else {
                return Ok(None);
            };
            if !kind.is_dir() {
                return Err(Error::InvalidKey(prefix.to_string()));
            }
            require_read_caller(caller)?;
            fs::read_dir(&path)
                .map(|entries| Some(Self(entries)))
                .map_err(|error| Error::io(&path, error))
        }

        pub(crate) fn next(&mut self, _: &Weak<()>) -> io::Result<Option<Entry>> {
            self.0.next().transpose().map(|entry| entry.map(Entry))
        }

        pub(crate) fn is_regular(&self, entry: &Entry) -> io::Result<bool> {
            entry.0.file_type().map(|kind| kind.is_file())
        }

        pub(crate) fn certifies_complete(&self, _: &Path, _: &ObjectKey, _: &Weak<()>) -> bool {
            // This platform path opens by name, so it cannot certify that it enumerated the inspected directory.
            false
        }
    }

    pub(crate) fn open_regular(
        root: &Path,
        key: &ObjectKey,
        caller: &Weak<()>,
    ) -> Result<Option<fs::File>> {
        let Some((path, kind)) = inspect_read_path(root, key, caller)? else {
            return Ok(None);
        };
        if !kind.is_file() {
            return Err(Error::InvalidKey(key.to_string()));
        }
        require_read_caller(caller)?;
        match fs::File::open(&path) {
            Ok(file) => Ok(Some(file)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Error::io(&path, error)),
        }
    }

    pub(crate) struct PinnedDirectory;

    impl PinnedDirectory {
        pub(crate) fn open(
            _root: &Path,
            _prefix: &str,
            _caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            Ok(Some(Self))
        }

        pub(crate) fn open_child(
            &self,
            _component: &str,
            _path: &Path,
            _caller: &Weak<()>,
        ) -> Result<Option<Self>> {
            Ok(Some(Self))
        }

        pub(crate) fn open_regular(
            &self,
            root: &Path,
            key: &ObjectKey,
            _component: &str,
            _path: &Path,
            caller: &Weak<()>,
        ) -> Result<Option<fs::File>> {
            open_regular(root, key, caller)
        }
    }

    impl Entry {
        pub(crate) fn name(&self) -> OsString {
            self.0.file_name()
        }
    }
}

pub(crate) use platform::{Directory, Entry, PinnedDirectory, open_regular};
