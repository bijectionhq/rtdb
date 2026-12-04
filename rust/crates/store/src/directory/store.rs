//! The object store's conditional writes, which every draft-4 register is built on (IDEAL §2.2, §7, §8).
//!
//! A register is one object. A write is a conditional put: `If-None-Match: *` creates it, `If-Match: <tag>` replaces
//! exactly the version a reader observed. Nothing else is needed: the store linearizes each key, so each key is a
//! compare-and-set register, and a create-only marker is a put that only ever uses `If-None-Match`.
//!
//! Backends:
//! - [`FileStore`]: a directory (or memory) for development and simulation. Every operation takes an exclusive lock
//!   on the store's lock file, so several processes may share one directory.
//! - `S3Store` (feature `s3`, [`crate::directory::s3`]): production, on S3's conditional writes.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};

/// An object's entity tag: what `If-Match` names.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Tag(pub String);

/// The condition of one put.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expect {
    /// `If-None-Match: *`: the key holds nothing.
    Absent,
    /// `If-Match: tag`: the key holds exactly this version.
    Tag(Tag),
}

/// The outcome of a conditional put that reached a definite answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Put {
    /// The put applied; the object now has this tag.
    Applied(Tag),
    /// The condition failed. Re-read before acting.
    Conflict,
}

impl Put {
    pub fn applied(self) -> Option<Tag> {
        match self {
            Self::Applied(tag) => Some(tag),
            Self::Conflict => None,
        }
    }
}

pub enum ReadVersion {
    Missing,
    Unchanged,
    Changed(Vec<u8>, Tag),
}

/// One object store's conditional writes and listing. Keys are `/`-separated, each component non-empty and made of
/// `[A-Za-z0-9._-]` ([`check_key`]).
///
/// Errors are definite refusals, except those with code [`crate::directory::OUTCOME_UNKNOWN`], after which a put may have
/// applied: re-read before acting.
#[async_trait]
pub trait ConditionalStore: Send + Sync {
    /// The object at `key` and its tag. A strongly consistent read.
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Tag)>>;
    /// Reads the body only when the observed version differs from `known`.
    async fn get_version(&self, key: &str, known: Option<&Tag>) -> Result<ReadVersion> {
        Ok(match self.get(key).await? {
            None => ReadVersion::Missing,
            Some((_, tag)) if known == Some(&tag) => ReadVersion::Unchanged,
            Some((bytes, tag)) => ReadVersion::Changed(bytes, tag),
        })
    }

    /// Writes `bytes` at `key` if `expect` holds.
    async fn put(&self, key: &str, bytes: Vec<u8>, expect: Expect) -> Result<Put>;
    /// Deletes `key`, unconditionally. Only a key's own writer deletes it: a member its own item, a timer runner a
    /// marker it fired. Deleting nothing succeeds.
    async fn delete(&self, key: &str) -> Result<()>;
    /// Deletes the observed version, returning false if a different value holds the key.
    async fn delete_version(&self, _key: &str, _tag: &Tag) -> Result<bool> {
        Err(Anomaly::unsupported("rtdb.directory/delete-version", "The register store does not support conditional deletion"))
    }

    /// Keys under `prefix` in lexical order, after `after` when given, at most `limit`.
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>>;
}

/// Refuses a key with an empty component, a `.` or `..` component, or a byte outside `[A-Za-z0-9._-]`.
pub fn check_key(key: &str) -> Result<()> {
    let valid = !key.is_empty()
        && key.split('/').all(|part| {
            !part.is_empty() && part != "." && part != ".."
                && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        });
    if valid { Ok(()) } else { Err(Anomaly::incorrect("rtdb.directory/key", format!("Not a register key: {key:?}"))) }
}

/// The tag a [`FileStore`] gives an object: the SHA-256 of its bytes. Equal bytes share a tag, which is harmless for a
/// register: an `If-Match` on equal contents decides the same as one on the same write.
fn content_tag(bytes: &[u8]) -> Tag {
    let digest = Sha256::digest(bytes);
    Tag(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// The development backend: objects as files under a directory, or in memory.
pub struct FileStore {
    backend: Backend,
}

enum Backend {
    Memory(Mutex<BTreeMap<String, Vec<u8>>>),
    Directory { root: PathBuf },
}

const LOCK: &str = ".registers.lock";
const PENDING: &str = ".pending";

impl FileStore {
    /// A store that lives only as long as this value. For tests and the simulator.
    pub fn in_memory() -> Self {
        Self { backend: Backend::Memory(Mutex::default()) }
    }

    /// Opens, or creates, a store in directory `root`. Several processes may open the same directory.
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root).map_err(io)?;
        Ok(Self { backend: Backend::Directory { root: root.to_owned() } })
    }

    /// Runs `operation` under the exclusive lock of a directory store.
    fn locked<T>(root: &Path, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let lock = File::options().read(true).write(true).create(true).truncate(false).open(root.join(LOCK)).map_err(io)?;
        lock.lock().map_err(io)?;
        let outcome = operation();
        let _ = lock.unlock();
        outcome
    }

    fn read_file(path: &Path) -> Result<Option<Vec<u8>>> {
        match fs::read(path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(io(error)),
        }
    }

    /// Writes `bytes` to `path` with a write, fsync and rename, then syncs the directory.
    fn write_file(root: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
        let parent = path.parent().ok_or_else(|| Anomaly::fault("rtdb.directory/store", "A register path has no parent"))?;
        fs::create_dir_all(parent).map_err(io)?;
        let pending = root.join(PENDING);
        match fs::remove_file(&pending) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(io(error)),
        }
        let mut file = File::create_new(&pending).map_err(io)?;
        file.write_all(bytes).map_err(io)?;
        file.sync_all().map_err(io)?;
        drop(file);
        fs::rename(&pending, path).map_err(|error| crate::directory::outcome_unknown(format!("A register was not persisted: {error}")))?;
        crate::open_for_sync(parent).and_then(|directory| directory.sync_all())
            .map_err(|error| crate::directory::outcome_unknown(format!("A register's directory was not synced: {error}")))
    }

    fn walk(directory: &Path, relative: &str, into: &mut Vec<String>) -> Result<()> {
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(io(error)),
        };
        for entry in entries {
            let entry = entry.map_err(io)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') { continue; }
            let key = if relative.is_empty() { name.clone() } else { format!("{relative}/{name}") };
            if entry.file_type().map_err(io)?.is_dir() {
                Self::walk(&entry.path(), &key, into)?;
            } else {
                into.push(key);
            }
        }
        Ok(())
    }
}

fn decide(current: Option<&[u8]>, expect: &Expect) -> bool {
    match (expect, current) {
        (Expect::Absent, current) => current.is_none(),
        (Expect::Tag(tag), Some(current)) => content_tag(current) == *tag,
        (Expect::Tag(_), None) => false,
    }
}

fn select(mut keys: Vec<String>, prefix: &str, after: Option<&str>, limit: usize) -> Vec<String> {
    keys.retain(|key| key.starts_with(prefix) && after.is_none_or(|after| key.as_str() > after));
    keys.sort();
    keys.truncate(limit);
    keys
}

#[async_trait]
impl ConditionalStore for FileStore {
    async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, Tag)>> {
        check_key(key)?;
        let bytes = match &self.backend {
            Backend::Memory(objects) => objects.lock().get(key).cloned(),
            Backend::Directory { root } => Self::locked(root, || Self::read_file(&root.join(key)))?,
        };
        Ok(bytes.map(|bytes| {
            let tag = content_tag(&bytes);
            (bytes, tag)
        }))
    }

    async fn put(&self, key: &str, bytes: Vec<u8>, expect: Expect) -> Result<Put> {
        check_key(key)?;
        let tag = content_tag(&bytes);
        match &self.backend {
            Backend::Memory(objects) => {
                let mut objects = objects.lock();
                if !decide(objects.get(key).map(Vec::as_slice), &expect) { return Ok(Put::Conflict); }
                objects.insert(key.to_owned(), bytes);
            }
            Backend::Directory { root } => {
                let path = root.join(key);
                let applied = Self::locked(root, || {
                    let current = Self::read_file(&path)?;
                    if !decide(current.as_deref(), &expect) { return Ok(false); }
                    Self::write_file(root, &path, &bytes)?;
                    Ok(true)
                })?;
                if !applied { return Ok(Put::Conflict); }
            }
        }
        Ok(Put::Applied(tag))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        check_key(key)?;
        match &self.backend {
            Backend::Memory(objects) => {
                objects.lock().remove(key);
                Ok(())
            }
            Backend::Directory { root } => Self::locked(root, || match fs::remove_file(root.join(key)) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
                Err(error) => Err(io(error)),
            }),
        }
    }

    async fn delete_version(&self, key: &str, tag: &Tag) -> Result<bool> {
        check_key(key)?;
        match &self.backend {
            Backend::Memory(objects) => {
                let mut objects = objects.lock();
                if objects.get(key).is_some_and(|bytes| content_tag(bytes) != *tag) { return Ok(false); }
                objects.remove(key);
                Ok(true)
            }
            Backend::Directory { root } => Self::locked(root, || {
                let path = root.join(key);
                let Some(bytes) = Self::read_file(&path)? else { return Ok(true); };
                if content_tag(&bytes) != *tag { return Ok(false); }
                fs::remove_file(path).map_err(io)?;
                Ok(true)
            }),
        }
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        let keys = match &self.backend {
            Backend::Memory(objects) => objects.lock().keys().filter(|key| key.starts_with(prefix)).cloned().collect(),
            Backend::Directory { root } => {
                // Walk only the directory the prefix's complete components name.
                let base = prefix.rsplit_once('/').map_or("", |(base, _)| base);
                let mut keys = Vec::new();
                Self::locked(root, || Self::walk(&root.join(base), base, &mut keys))?;
                keys
            }
        };
        Ok(select(keys, prefix, after, limit))
    }
}

fn io(error: std::io::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/store", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn conditional_writes(store: &dyn ConditionalStore) {
        let created = store.put("route/c/orders", b"a".to_vec(), Expect::Absent).await.unwrap().applied().unwrap();
        assert_eq!(store.put("route/c/orders", b"b".to_vec(), Expect::Absent).await.unwrap(), Put::Conflict);
        let (bytes, tag) = store.get("route/c/orders").await.unwrap().unwrap();
        assert_eq!((bytes.as_slice(), &tag), (b"a".as_slice(), &created));
        let replaced = store.put("route/c/orders", b"b".to_vec(), Expect::Tag(tag.clone())).await.unwrap().applied().unwrap();
        // A stale tag loses.
        assert_eq!(store.put("route/c/orders", b"c".to_vec(), Expect::Tag(tag)).await.unwrap(), Put::Conflict);
        assert_eq!(store.get("route/c/orders").await.unwrap().unwrap().1, replaced);
        store.put("route/c/other", b"x".to_vec(), Expect::Absent).await.unwrap();
        store.put("route/d/x", b"x".to_vec(), Expect::Absent).await.unwrap();
        assert_eq!(store.list("route/c/", None, 10).await.unwrap(), vec!["route/c/orders", "route/c/other"]);
        assert_eq!(store.list("route/c/", Some("route/c/orders"), 10).await.unwrap(), vec!["route/c/other"]);
        store.delete("route/c/orders").await.unwrap();
        store.delete("route/c/orders").await.unwrap();
        assert!(store.get("route/c/orders").await.unwrap().is_none());
        assert!(store.get("route/../x").await.is_err());
    }

    #[tokio::test]
    async fn memory_and_directory_stores_are_compare_and_set_registers() {
        conditional_writes(&FileStore::in_memory()).await;
        let directory = tempdir();
        conditional_writes(&FileStore::open(&directory).unwrap()).await;
        let _ = fs::remove_dir_all(directory);
    }

    fn tempdir() -> PathBuf {
        let path = std::env::temp_dir().join(format!("rtdb-registers-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(&path).unwrap();
        path
    }
}
