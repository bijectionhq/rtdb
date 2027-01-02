//! Directory cursors for direct-member listing.
//! Native directory handles anchor a census through its final page.

use std::{ffi::OsString, path::Path, sync::Weak};

use rtdb_unit_contract::{ObjectKey, error::Result};

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
mod platform {
    use std::{
        fs::{File, OpenOptions},
        io,
        os::unix::{
            ffi::OsStringExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    };

    use rtdb_unit_contract::error::Error;
    use rustix::fs::{AtFlags, Dir, DirEntry, FileType, Mode, OFlags, openat, statat};

    use super::*;
    use crate::{
        directory_io::require_read_caller,
        settled::{directory_read, regular_hint},
    };

    // Darwin AT_SYMLINK_NOFOLLOW_ANY from <sys/fcntl.h>.
    #[cfg(target_vendor = "apple")]
    const NO_LINKS: AtFlags = AtFlags::from_bits_retain(0x0800);

    #[cfg(target_vendor = "apple")]
    pub(crate) fn checked_directory(path: &Path) -> bool {
        statat(rustix::fs::CWD, path, NO_LINKS).is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode).is_dir())
    }

    pub(crate) struct Directory {
        stream: Dir,
        identity: (u64, u64),
    }

    pub(crate) struct Entry(DirEntry);

    impl Directory {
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
            let stream = Dir::new(file).map_err(|error| Error::io(&path, io::Error::from(error)))?;
            Ok(Some(Self { stream, identity }))
        }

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
                let Some(entry) = directory_read(self.stream.read())? else {
                    return Ok(None);
                };
                if crate::settled::is_dot_entry(entry.file_name().to_bytes()) {
                    continue;
                }
                return Ok(Some(Entry(entry)));
            }
        }

        pub(crate) fn is_regular(&self, entry: &Entry) -> io::Result<bool> {
            let kind = entry.0.file_type();
            if let Some(regular) = regular_hint(kind as u32, FileType::Unknown as u32, FileType::RegularFile as u32) {
                return Ok(regular);
            }
            let stat = statat(self.stream.fd()?, entry.0.file_name(), AtFlags::SYMLINK_NOFOLLOW)?;
            Ok(FileType::from_raw_mode(stat.st_mode).is_file())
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
            OsString::from_vec(self.0.file_name().to_bytes().to_vec())
        }
    }

    fn identity(file: &File) -> io::Result<(u64, u64)> {
        let metadata = file.metadata()?;
        Ok((metadata.dev(), metadata.ino()))
    }

    /// Observe children relative to a single directory descriptor and recheck its identity before returning.
    fn with_parent<T>(
        root: &Path,
        key: &ObjectKey,
        caller: &Weak<()>,
        read: impl FnOnce(&File, (&str, &str)) -> Result<T>,
    ) -> Result<Option<T>> {
        let (prefix, name) = crate::settled::path_pair(key.as_str().rsplit_once('/'), ("", key.as_str()));
        let Some(directory) = open_directory(root, prefix, caller)? else {
            return Ok(None);
        };
        let result = read(&directory, (prefix, name))?;
        require_read_caller(caller)?;
        let held = identity(&directory).map_err(|error| Error::io(root.join(key.as_str()), error))?;
        crate::settled::confirmed(Some(result), same_directory(root, prefix, held, caller)?)
            .ok_or_else(|| Error::InvalidKey(key.to_string()))
    }

    pub(crate) fn open_regular(
        root: &Path,
        key: &ObjectKey,
        caller: &Weak<()>,
    ) -> Result<Option<File>> {
        Ok(guarded_regular(root, key, caller, || Ok(()))?.and_then(|(_, file)| file))
    }

    /// Acquire the caller's guard before observing the child. No guard is
    /// needed if the directory walk itself confirms a missing ancestor.
    pub(crate) fn guarded_regular<G>(
        root: &Path,
        key: &ObjectKey,
        caller: &Weak<()>,
        guard: impl FnOnce() -> Result<G>,
    ) -> Result<Option<(G, Option<File>)>> {
        with_parent(root, key, caller, |directory, (_, name)| {
            let guard = guard()?;
            let file = open_at(directory, name, || root.join(key.as_str()), OFlags::NONBLOCK, caller)?;
            Ok((guard, file))
        })
    }

    /// Open siblings one at a time under a single parent observation.
    /// The caller holds all observations until the directory is confirmed.
    pub(crate) fn visit_siblings(
        root: &Path,
        first: &ObjectKey,
        rest: &[ObjectKey],
        caller: &Weak<()>,
        mut visit: impl FnMut(&File, &Path, &ObjectKey) -> Result<()>,
    ) -> Result<()> {
        with_parent(root, first, caller, |directory, (prefix, name)| {
            let mut path = root.join(prefix);
            let mut open = |key: &ObjectKey, component: &str| -> Result<()> {
                path.push(component);
                if let Some(file) = open_at(directory, component, || &path, OFlags::NONBLOCK, caller)? {
                    visit(&file, &path, key)?;
                }
                path.pop();
                Ok(())
            };
            open(first, name)?;
            for key in rest {
                let (parent, name) = crate::settled::path_pair(key.as_str().rsplit_once('/'), ("", key.as_str()));
                if parent != prefix { return Err(Error::InvalidKey(key.to_string())); }
                open(key, name)?;
            }
            Ok(())
        }).map(|_| ())
    }

    fn same_directory(root: &Path, prefix: &str, expected: (u64, u64), caller: &Weak<()>) -> Result<bool> {
        // One lookup can prove a match. An ancestor of the configured root may
        // itself be a link, so let the anchored lookup decide those paths.
        #[cfg(target_vendor = "apple")]
        {
            require_read_caller(caller)?;
            match statat(rustix::fs::CWD, crate::directory_io::object_path(root, prefix), NO_LINKS) {
                Ok(stat) if FileType::from_raw_mode(stat.st_mode).is_dir() => {
                    let observed = (stat.st_dev as u64, stat.st_ino);
                    return Ok(crate::settled::is_same_identity(expected, observed));
                }
                Ok(_) => return Ok(false),
                Err(rustix::io::Errno::LOOP | rustix::io::Errno::NAMETOOLONG) => {}
                Err(rustix::io::Errno::NOENT) => return Ok(false),
                Err(error) => return Err(Error::io(root.join(prefix), io::Error::from(error))),
            }
        }
        let DirectoryPath::Open(current) = walk_directory(root, prefix, caller)? else { return Ok(false); };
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
            // Confirm the same component is still missing at the open parent.
            // Recheck the parent's identity at its original path as for a file.
            let invalid = || Error::InvalidKey(root.join(prefix).display().to_string());
            let ancestor = prefix.strip_suffix(suffix).ok_or_else(invalid)?.trim_end_matches('/');
            let (name, _) = crate::settled::path_pair(suffix.split_once('/'), (suffix, ""));
            require_read_caller(caller)?;
            match statat(&parent, name, AtFlags::SYMLINK_NOFOLLOW) {
                Err(rustix::io::Errno::NOENT) => {}
                Err(error) => return Err(Error::io(root.join(prefix), io::Error::from(error))),
                Ok(_) => return Err(invalid()),
            }
            require_read_caller(caller)?;
            let held = identity(&parent).map_err(|error| Error::io(root.join(prefix), error))?;
            crate::settled::confirmed(None, same_directory(root, ancestor, held, caller)?).ok_or_else(invalid)
        }
    }

    fn open_root(root: &Path, caller: &Weak<()>) -> Result<File> {
        require_read_caller(caller)?;
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(root)
            .map_err(|error| Error::io(root, error))
    }

    fn walk_directory<'a>(
        root: &Path,
        prefix: &'a str,
        caller: &Weak<()>,
    ) -> Result<DirectoryPath<'a>> {
        // A successful openat2 rejects links in every component. If the last
        // directory is missing, keep its parent open for the ordinary absence
        // check. Leave older kernels, links above the root, long paths and all
        // other errors to the anchored walk below.
        #[cfg(target_os = "linux")]
        if !prefix.is_empty() {
            use rustix::fs::{CWD, ResolveFlags, openat2};

            let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY;
            let open = |path: &Path| openat2(CWD, path, flags, Mode::empty(), ResolveFlags::NO_SYMLINKS);
            let mut path = crate::directory_io::object_path(root, prefix);
            require_read_caller(caller)?;
            match open(&path) {
                Ok(file) => return Ok(DirectoryPath::Open(File::from(file))),
                Err(rustix::io::Errno::NOENT) => {
                    if let Some((_, name)) = prefix.rsplit_once('/') {
                        path.pop();
                        require_read_caller(caller)?;
                        if let Ok(parent) = open(&path) {
                            return walk_suffix(File::from(parent), path, name, caller);
                        }
                    }
                }
                Err(_) => {}
            }
        }
        // Darwin refuses links throughout a path in one lookup. A link above
        // the root or a path beyond PATH_MAX still needs the anchored walk.
        #[cfg(target_vendor = "apple")]
        if !prefix.is_empty() {
            let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW_ANY;
            let mut parents = prefix.rmatch_indices('/').map(|(end, _)| end);
            let mut suffix = "";
            let mut path = crate::directory_io::object_path(root, prefix);
            loop {
                require_read_caller(caller)?;
                match openat(rustix::fs::CWD, &path, flags, Mode::empty()) {
                    Ok(file) => return walk_suffix(File::from(file), path, suffix, caller),
                    Err(rustix::io::Errno::NOENT) => {
                        // Try the immediate parents first. If several components
                        // are missing, bisect the rest to bound the number of probes.
                        let next = if suffix.contains('/') {
                            let ancestors: Vec<_> = parents.by_ref().collect();
                            let missing = ancestors.partition_point(|&end| {
                                let (name, _) = prefix.split_at(end);
                                path.clear();
                                path.push(root);
                                path.push(name);
                                require_read_caller(caller).is_ok()
                                    && matches!(statat(rustix::fs::CWD, &path, NO_LINKS), Err(rustix::io::Errno::NOENT))
                            });
                            ancestors.get(missing).copied()
                        } else {
                            parents.next()
                        };
                        let Some(end) = next else { break };
                        let (parent, rest) = prefix.split_at(end);
                        suffix = rest.trim_start_matches('/');
                        path.clear();
                        path.push(root);
                        path.push(parent);
                    }
                    Err(rustix::io::Errno::LOOP | rustix::io::Errno::NAMETOOLONG) => break,
                    Err(error) => return Err(Error::io(path, io::Error::from(error))),
                }
            }
        }
        walk_suffix(open_root(root, caller)?, root.to_path_buf(), prefix, caller)
    }

    /// Check the first missing name relative to a held parent, even if a
    /// previous lookup of the whole path reported its absence.
    fn walk_suffix<'a>(
        mut directory: File,
        mut path: std::path::PathBuf,
        mut suffix: &'a str,
        caller: &Weak<()>,
    ) -> Result<DirectoryPath<'a>> {
        while !suffix.is_empty() {
            let (component, remaining) = crate::settled::path_pair(suffix.split_once('/'), (suffix, ""));
            path.push(component);
            let Some(child) = open_at(&directory, component, || &path, OFlags::DIRECTORY, caller)?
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

    fn open_at<P: Into<std::path::PathBuf>>(
        parent: &File,
        component: &str,
        path: impl FnOnce() -> P,
        flags: OFlags,
        caller: &Weak<()>,
    ) -> Result<Option<File>> {
        require_read_caller(caller)?;
        let flags = flags | OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        // Components come from a validated ObjectKey. Let rustix borrow the
        // short name and construct the full path only to explain an error.
        match openat(parent, component, flags, Mode::empty()) {
            Ok(fd) => Ok(Some(File::from(fd))),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(error) => Err(Error::io(path(), io::Error::from(error))),
        }
    }

    #[cfg(test)]
    #[test]
    fn an_unknown_directory_guards_the_child_and_rechecks_its_parent_after_waiting() {
        use std::{fs, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let key = ObjectKey::new("members/data").unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let missing = guarded_regular(root, &key, &caller, || -> Result<()> {
            panic!("a missing ancestor should not take the writer lock")
        }).unwrap();
        assert!(missing.is_none());
        fs::create_dir(root.join("members")).unwrap();
        let observed = guarded_regular(root, &key, &caller, || {
            fs::write(root.join(key.as_str()), b"x").unwrap();
            Ok(())
        }).unwrap();
        assert!(matches!(observed, Some(((), Some(_)))));
        let rebound = guarded_regular(root, &key, &caller, || {
            fs::rename(root.join("members"), root.join("old")).unwrap();
            fs::create_dir(root.join("members")).unwrap();
            Ok(())
        });
        assert!(matches!(rebound, Err(Error::InvalidKey(_))));
    }

    #[cfg(test)]
    #[test]
    fn a_member_open_builds_its_diagnostic_path_only_on_error() {
        use std::{fs, os::unix::fs::symlink, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        fs::write(root.join("data"), b"x").unwrap();
        symlink("data", root.join("alias")).unwrap();
        let directory = File::open(root).unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let unexpected = || -> &'static Path { panic!("no diagnostic needed") };
        assert!(open_at(&directory, "data", unexpected, OFlags::NONBLOCK, &caller).unwrap().is_some());
        assert!(open_at(&directory, "missing", unexpected, OFlags::NONBLOCK, &caller).unwrap().is_none());
        let error = open_at(&directory, "alias", || root.join("alias"), OFlags::NONBLOCK, &caller).unwrap_err();
        assert!(matches!(error, Error::Io { path, .. } if path == root.join("alias")));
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
        let (mut directory, second) = std::thread::spawn(move || {
            let second = directory.next(&caller).unwrap().unwrap();
            (directory, second)
        }).join().unwrap();
        let caller = Arc::downgrade(&demand);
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
    fn only_an_exhausted_directory_stream_means_eof() {
        let read = directory_read::<u8, rustix::io::Errno>;
        assert_eq!(read(Some(Ok(7))), Ok(Some(7)));
        assert_eq!(read(None), Ok(None));
        assert_eq!(read(Some(Err(rustix::io::Errno::IO))), Err(rustix::io::Errno::IO));
    }

    #[cfg(test)]
    #[test]
    fn only_an_unknown_directory_type_needs_a_lookup() {
        let hint = |kind: FileType| regular_hint(kind as u32, FileType::Unknown as u32, FileType::RegularFile as u32);
        assert_eq!(hint(FileType::Unknown), None);
        assert_eq!(hint(FileType::RegularFile), Some(true));
        assert_eq!(hint(FileType::Symlink), Some(false));
        assert_eq!(hint(FileType::Directory), Some(false));
    }

    #[cfg(all(test, target_os = "linux"))]
    #[test]
    fn long_directory_paths_still_open_and_confirm_absence_by_component() {
        use std::sync::Arc;
        use rustix::fs::mkdirat;

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let mut directory = open_root(root, &caller).unwrap();
        let component = "d".repeat(200);
        let mut prefix = String::new();
        while prefix.len() <= libc::PATH_MAX as usize {
            mkdirat(&directory, component.as_str(), Mode::RWXU).unwrap();
            directory = File::from(openat(&directory, component.as_str(), OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty()).unwrap());
            if !prefix.is_empty() { prefix.push('/'); }
            prefix.push_str(&component);
        }
        let found = open_directory(root, &prefix, &caller).unwrap().unwrap();
        assert_eq!(identity(&found).unwrap(), identity(&directory).unwrap());
        prefix.push_str("/missing/leaf");
        assert!(open_directory(root, &prefix, &caller).unwrap().is_none());
        drop(demand);
        assert!(matches!(open_directory(root, &prefix, &caller), Err(Error::Closed(_))));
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
    fn a_nested_member_stays_bound_to_the_same_path_without_links_below_the_root() {
        use std::{fs, os::unix::fs::symlink, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let base = disk.path().canonicalize().unwrap();
        let root = base.join("real/store");
        let key = ObjectKey::new("log/cell/pool/member").unwrap();
        fs::create_dir_all(root.join("log/cell/pool")).unwrap();
        fs::write(root.join(key.as_str()), b"original").unwrap();
        symlink("real", base.join("alias")).unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        assert!(open_regular(&root, &key, &caller).unwrap().is_some());
        assert!(open_regular(&base.join("alias/store"), &key, &caller).unwrap().is_some());

        let result = with_parent(&root, &key, &caller, |directory, (_, name)| {
            let item = open_at(directory, name, || root.join(key.as_str()), OFlags::NONBLOCK, &caller)?;
            assert!(item.is_some());
            fs::rename(root.join("log/cell"), root.join("log/old")).unwrap();
            symlink("old", root.join("log/cell")).unwrap();
            Ok(item)
        });
        assert!(result.is_err());
        assert!(open_regular(&root, &key, &caller).is_err());
        let absent = ObjectKey::new("log/cell/pool/missing/table").unwrap();
        assert!(open_regular(&root, &absent, &caller).is_err());
    }

    #[cfg(test)]
    #[test]
    fn sibling_opens_stay_on_the_original_directory_and_refuse_a_change_of_identity() {
        use std::{fs, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        fs::create_dir(root.join("members")).unwrap();
        fs::write(root.join("members/a"), b"a").unwrap();
        fs::write(root.join("members/b"), b"bb").unwrap();
        let [a, b, away] = ["members/a", "members/b", "other/b"].map(|key| ObjectKey::new(key).unwrap());
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        assert!(matches!(visit_siblings(root, &a, &[away], &caller, |_, _, _| Ok(())), Err(Error::InvalidKey(_))));
        let mut lengths = Vec::new();
        let result = visit_siblings(root, &a, &[b], &caller, |file, path, key| {
            assert_eq!(path, root.join(key.as_str()));
            lengths.push(file.metadata().unwrap().len());
            if key == &a {
                fs::rename(root.join("members"), root.join("old")).unwrap();
                fs::create_dir(root.join("members")).unwrap();
                fs::write(root.join("members/b"), b"replacement").unwrap();
            }
            Ok(())
        });
        assert_eq!(lengths, [1, 2]);
        assert!(matches!(result, Err(Error::InvalidKey(_))));
    }

    #[cfg(test)]
    #[test]
    fn a_replaced_parent_refuses_even_an_already_open_child() {
        use std::{fs, sync::Arc};

        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let key = ObjectKey::new("members/item").unwrap();
        fs::create_dir(root.join("members")).unwrap();
        fs::write(root.join(key.as_str()), b"original").unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        let result = with_parent(root, &key, &caller, |directory, (prefix, name)| {
            assert_eq!((prefix, name), ("members", "item"));
            let file = open_at(directory, name, || root.join(key.as_str()), OFlags::NONBLOCK, &caller)?;
            assert!(file.is_some());
            fs::rename(root.join(prefix), root.join("old")).unwrap();
            fs::create_dir(root.join(prefix)).unwrap();
            fs::write(root.join(key.as_str()), b"replacement").unwrap();
            Ok(file)
        });
        assert!(matches!(result, Err(Error::InvalidKey(name)) if name == key.as_str()));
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
        let deep = "registers/members/pool/data/records/part/table/key";
        let missing = walk_directory(root, deep, &caller).unwrap();
        assert!(matches!(&missing, DirectoryPath::Missing { suffix: "pool/data/records/part/table/key", .. }));
        assert!(missing.confirm(root, deep, &caller).unwrap().is_none());
        let advanced = walk_directory(root, deep, &caller).unwrap();
        fs::create_dir(root.join(prefix)).unwrap();
        assert!(advanced.confirm(root, deep, &caller).is_err(), "the first missing name changed");
        fs::remove_dir(root.join(prefix)).unwrap();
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

    use rtdb_unit_contract::error::Error;

    use super::*;
    use crate::directory_io::require_read_caller;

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
        let (prefix, _) = crate::settled::path_pair(key.as_str().rsplit_once('/'), ("", key.as_str()));
        let Some(_directory_leases) = lock_directories(root, prefix, caller)? else {
            return Ok(None);
        };
        let path = root.join(key.as_str());
        require_read_caller(caller)?;
        let opened = OpenOptions::new().read(true).custom_flags(FILE_FLAG_OPEN_REPARSE_POINT).open(&path);
        let Some(file) = crate::directory_io::optional_path(&path, opened)? else { return Ok(None) };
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

    fn open_locked_directory(path: &Path, is_root: bool, caller: &Weak<()>) -> Result<Option<File>> {
        require_read_caller(caller)?;
        // While held, these handles deny write and delete access to the
        // directory objects themselves, including renames and reparse changes.
        let opened = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path);
        let missing = opened.as_ref().is_err_and(|error| error.kind() == io::ErrorKind::NotFound);
        let Some(directory) = crate::bucket_step::optional(opened, crate::settled::optional_directory(is_root, missing))
            .map_err(|error| Error::io(path, error))? else { return Ok(None) };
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
        let Some(lease) = open_locked_directory(root, true, caller)? else { return Ok(None) };
        let mut directories = vec![lease];
        for component in prefix.split('/').filter(|component| !component.is_empty()) {
            path.push(component);
            let Some(directory) = open_locked_directory(&path, false, caller)? else { return Ok(None) };
            directories.push(directory);
        }
        Ok(Some(directories))
    }
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
mod platform {
    use std::{fs, io};

    use rtdb_unit_contract::error::Error;

    use super::*;
    use crate::directory_io::{inspect_read_path, require_read_caller};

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
        crate::directory_io::optional_path(&path, fs::File::open(&path))
    }

    impl Entry {
        pub(crate) fn name(&self) -> OsString {
            self.0.file_name()
        }
    }
}

pub(crate) use platform::{Directory, Entry, open_regular};
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
pub(crate) use platform::guarded_regular;
#[cfg(target_vendor = "apple")]
pub(crate) use platform::checked_directory;
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
pub(crate) use platform::visit_siblings;
