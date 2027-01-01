//! Local conditional objects for a process's key and register buckets.
//! Publications hold the exclusive file lock across observation, comparison, publication and directory sync.
//! Readers share the lock while observing names and settling interrupted publications.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use bijection_effects::{Monotonic, run_offloaded};
use bijection_object_store::{Bucket, BucketEntries, BucketListPage, Condition, Objects, RegisterError, Tag, Versioning, bucket_rules};
use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_blob::durable::{Barriers, Written, sync_entry};
use sha2::{Digest, Sha256};

use crate::{
    bucket_step::{self, Entry},
    durability::{AppleSync, Publication},
    settled,
};

pub struct FileBucket {
    name: String,
    root: PathBuf,
    policy: AppleSync,
    clock: Arc<dyn Monotonic>,
}

fn failed(error: io::Error) -> RegisterError { RegisterError::Failed(error.to_string()) }

fn invalid() -> io::Error { io::ErrorKind::InvalidData.into() }

fn tag(bytes: &[u8]) -> Tag { Tag(format!("{:x}", Sha256::digest(bytes))) }

// The shared local key directory uses one level per byte of a pair of fixed-width identifiers.
fn relative(key: &str) -> io::Result<PathBuf> {
    if !key.split('/').all(|part| bucket_step::component(part.as_bytes())) { return Err(invalid()); }
    let mut parts = key.split('/');
    if let (Some(keys), Some(scope), Some(log)) = (parts.next(), parts.next(), parts.next())
        && bucket_step::log_prefix(keys == "keys", log == "log")
    {
        return log_path(scope, parts);
    }
    Ok(PathBuf::from(format!("{key}.obj")))
}

fn log_path<'a>(scope: &str, mut parts: impl Iterator<Item = &'a str>) -> io::Result<PathBuf> {
    let (row, segment, column) = bucket_step::log_components(parts.next(), parts.next(), parts.next()).ok_or_else(invalid)?;
    if !bucket_step::log_pair(row.as_bytes(), segment == "seg", column.as_bytes(), parts.next().is_some()) {
        return Err(invalid());
    }
    let mut path = PathBuf::from("keys").join(scope).join("log");
    for byte in row.as_bytes().chunks_exact(2).chain(column.as_bytes().chunks_exact(2)) {
        path.push(std::str::from_utf8(byte).map_err(|_| invalid())?);
    }
    path.set_extension("obj");
    Ok(path)
}

fn name_of(parent: &Path, leaf: &str) -> io::Result<String> {
    let parts = parent.iter().map(|s| s.to_str().ok_or_else(invalid)).chain([Ok(leaf)]).collect::<io::Result<Vec<_>>>()?;
    match parts.as_slice() {
        [keys, scope, log, digits @ ..] if bucket_step::log_prefix(*keys == "keys", *log == "log") => {
            let pairs = digits.iter().all(|s| bucket_step::hex(s.as_bytes(), 2));
            let mid = bucket_step::log_midpoint(digits.len(), pairs).ok_or_else(invalid)?;
            let (row, column) = digits.split_at(mid);
            let mut key = String::with_capacity("keys//log//seg/".len() + scope.len() + digits.len() * 2);
            key.push_str("keys/");
            key.push_str(scope);
            key.push_str("/log/");
            key.extend(row.iter().copied());
            key.push_str("/seg/");
            key.extend(column.iter().copied());
            Ok(key)
        }
        _ => Ok(parts.join("/")),
    }
}

struct ReadLock { _file: File }
struct WriteLock(File);

fn open_lock(root: &Path) -> io::Result<File> {
    fs::create_dir_all(root)?;
    File::options().create(true).truncate(false).read(true).write(true).open(root.join(".lock"))
}

fn read_lock(root: &Path) -> io::Result<ReadLock> {
    let file = open_lock(root)?;
    file.lock_shared()?;
    Ok(ReadLock { _file: file })
}

fn write_lock(root: &Path) -> io::Result<WriteLock> {
    let file = open_lock(root)?;
    file.lock()?;
    Ok(WriteLock(file))
}

fn announce(writer: &WriteLock) -> io::Result<()> {
    let mut lock = &writer.0;
    let length = bucket_step::counter_bytes(lock.metadata()?.len()).ok_or_else(invalid)?;
    let mut raw = [0; 8];
    let bytes = raw.get_mut(..length).ok_or_else(invalid)?;
    lock.read_exact(bytes)?;
    let count = settled::decode_change_count(bytes).ok_or_else(invalid)?;
    lock.rewind()?;
    lock.write_all(&settled::raised(count).ok_or_else(invalid)?.to_be_bytes())
}

pub(crate) fn if_present<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    let missing = result.as_ref().is_err_and(|error| error.kind() == io::ErrorKind::NotFound);
    bucket_step::optional(result, missing)
}

fn current_tag(media: &Publication<'_>, file: &Path) -> io::Result<Option<Tag>> {
    let Some(mut input) = if_present(File::open(file))? else { return Ok(None) };
    let mut digest = Sha256::new();
    io::copy(&mut input, &mut digest)?;
    media.sync_entry(file)?;
    Ok(Some(Tag(format!("{:x}", digest.finalize()))))
}

fn walk(
    media: &Publication<'_>, prefix: &str, after: Option<&str>, mut visit: impl FnMut(String, u64),
) -> io::Result<()> {
    let mut pending = vec![media.root.to_owned()];
    while let Some(directory) = pending.pop() {
        let parent = directory.strip_prefix(media.root).map_err(|_| invalid())?;
        // The bucket lock excludes every rename until the walk ends.
        // Settling one matching name settles all its siblings for this walk.
        let mut settled = false;
        for item in fs::read_dir(&directory)? {
            let item = item?;
            let name = item.file_name().into_string().map_err(|_| invalid())?;
            if !bucket_step::visible(name.as_bytes()) { continue; }
            let kind = item.file_type()?;
            match bucket_step::entry(kind.is_dir(), kind.is_file(), name.strip_suffix(".obj")) {
                Entry::Directory => pending.push(item.path()),
                Entry::Object(leaf) => {
                    let key = name_of(parent, leaf)?;
                    let due = bucket_rules::is_due(key.as_bytes(), after.map(str::as_bytes));
                    if bucket_step::listed(key.starts_with(prefix), due) {
                        if !settled {
                            media.sync_entry(&item.path())?;
                            settled = true;
                        }
                        visit(key, item.metadata()?.len());
                    }
                }
                Entry::Skip => {},
                Entry::Invalid => return Err(invalid()),
            }
        }
    }
    Ok(())
}

impl FileBucket {
    pub fn new(name: &str, root: impl Into<PathBuf>, policy: AppleSync, clock: Arc<dyn Monotonic>) -> Self {
        Self { name: name.to_owned(), root: root.into(), policy, clock }
    }

    fn access<'a, L: 'static, T: Send + 'static>(
        &'a self, lock: fn(&Path) -> io::Result<L>,
        work: impl FnOnce(Publication<'_>, L) -> Result<T, RegisterError> + Send + 'static,
    ) -> BoxFuture<'a, Result<T, RegisterError>> {
        let root = self.root.clone();
        let apple_sync = self.policy;
        Box::pin(async move {
            run_offloaded(self.clock.as_ref(), move || {
                let exclusion = lock(&root).map_err(failed)?;
                sync_entry(&root, apple_sync.into()).map_err(failed)?;
                work(Publication { root: &root, apple_sync }, exclusion)
            }).await
        })
    }
}

impl Objects for FileBucket {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        let path = relative(key);
        self.access(read_lock, move |media, lock| {
            let live = media.root.join(path.map_err(failed)?);
            let Some(bytes) = if_present(fs::read(&live)).map_err(failed)? else { return Ok(None) };
            media.sync_entry(&live).map_err(failed)?;
            drop(lock);
            let current = tag(&bytes);
            Ok(Some((Bytes::from(bytes), current)))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        let path = relative(key);
        self.access(write_lock, move |media, lock| {
            let live = media.root.join(path.map_err(failed)?);
            let current = current_tag(&media, &live).map_err(failed)?;
            let put = bucket_rules::put(&condition, current.as_ref())?;
            let parent = live.parent().ok_or_else(|| failed(invalid()))?;
            if put.needs_links() { fs::create_dir_all(parent).map_err(failed)?; }
            // The same staging name is reclaimed on every replacement, including a tombstone.
            let leaf = live.file_name().and_then(|s| s.to_str()).ok_or_else(|| failed(invalid()))?;
            let staged = parent.join(format!(".{leaf}.tmp"));
            if_present(fs::remove_file(&staged)).map(drop).map_err(failed)?;
            let mut options = File::options();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.open(&staged).map_err(failed)?;
            let mut write = Written::opened(media, staged, &live, file);
            write.file().write_all(&bytes).map_err(failed)?;
            let synced = write.sync().map_err(failed)?;
            announce(&lock).map_err(failed)?;
            let published = synced.publish().map_err(|_| RegisterError::Ambiguous)?;
            published.settle().map_err(|_| RegisterError::Ambiguous)?;
            drop(lock);
            Ok(tag(&bytes))
        })
    }
}

impl Bucket for FileBucket {
    fn name(&self) -> &str { &self.name }

    fn versioning(&self) -> BoxFuture<'_, Result<Versioning, RegisterError>> {
        Box::pin(async { Ok(Versioning::Unversioned) })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<BucketEntries, RegisterError>> {
        Box::pin(async move { Ok(self.list_page(prefix, None, usize::MAX).await?.entries) })
    }

    fn list_page<'a>(
        &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
    ) -> BoxFuture<'a, Result<BucketListPage, RegisterError>> {
        let prefix = prefix.to_owned();
        let after = after.map(str::to_owned);
        self.access(read_lock, move |media, _lock| {
            bucket_rules::check_page(limit, "zero bucket page limit")?;
            let sought = bucket_rules::sought(limit);
            let mut entries = BTreeMap::new();
            walk(&media, &prefix, after.as_deref(), |key, len| {
                entries.insert(key, Some(len));
                if bucket_rules::is_cut(entries.len(), sought) { entries.pop_last(); }
            }).map_err(failed)?;
            let truncated = bucket_rules::is_cut(entries.len(), limit);
            Ok(BucketListPage { entries: entries.into_iter().take(limit).collect(), truncated })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_readers_overlap_and_exclude_publication_until_the_last_reader_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let first = read_lock(dir.path()).unwrap();
        let second = open_lock(dir.path()).unwrap();
        second.try_lock_shared().unwrap();
        let writer = open_lock(dir.path()).unwrap();
        assert!(matches!(writer.try_lock(), Err(fs::TryLockError::WouldBlock)));
        drop(first);
        assert!(matches!(writer.try_lock(), Err(fs::TryLockError::WouldBlock)));
        drop(second);
        writer.try_lock().unwrap();
        drop(writer);

        let held = write_lock(dir.path()).unwrap();
        let probe = open_lock(dir.path()).unwrap();
        assert!(matches!(probe.try_lock_shared(), Err(fs::TryLockError::WouldBlock)));
        assert!(matches!(probe.try_lock(), Err(fs::TryLockError::WouldBlock)));
        drop(held);
        probe.try_lock_shared().unwrap();
    }

    #[test]
    fn announcements_refuse_torn_and_exhausted_counters_without_writing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".lock");
        for raw in [vec![0; 7], vec![0; 9], vec![0xff; 8]] {
            fs::write(&path, &raw).unwrap();
            assert_eq!(announce(&write_lock(dir.path()).unwrap()).unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert_eq!(fs::read(&path).unwrap(), raw);
        }
        fs::write(&path, []).unwrap();
        for count in 1u64..=2 {
            announce(&write_lock(dir.path()).unwrap()).unwrap();
            assert_eq!(fs::read(&path).unwrap(), count.to_be_bytes());
        }
    }

    #[test]
    fn only_not_found_becomes_absence() {
        assert_eq!(if_present(Ok(7)).unwrap(), Some(7));
        assert_eq!(if_present::<()>(Err(io::ErrorKind::NotFound.into())).unwrap(), None);
        let denied = io::ErrorKind::PermissionDenied;
        assert_eq!(if_present::<()>(Err(denied.into())).unwrap_err().kind(), denied);
    }

    #[tokio::test]
    async fn listing_keeps_the_smallest_matching_names_and_one_lookahead() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = FileBucket::new("test", dir.path(), AppleSync::Fsync, rtdb_effects::system::monotonic());
        for key in ["p/z", "p/b", "p/a", "p/c", "q/a"] {
            bucket.put_if(key, Bytes::new(), Condition::Absent).await.unwrap();
        }
        fs::write(dir.path().join("p/.hidden.obj"), []).unwrap();
        fs::write(dir.path().join("p/ordinary"), []).unwrap();
        assert!(bucket.list_page("p/", None, 0).await.is_err());
        let first = bucket.list_page("p/", None, 2).await.unwrap();
        assert_eq!(first.entries, [("p/a".to_owned(), Some(0)), ("p/b".to_owned(), Some(0))]);
        assert!(first.truncated);
        let last = bucket.list_page("p/", Some("p/b"), 2).await.unwrap();
        assert_eq!(last.entries, [("p/c".to_owned(), Some(0)), ("p/z".to_owned(), Some(0))]);
        assert!(!last.truncated);
        assert_eq!(bucket.list("p/").await.unwrap().len(), 4);
    }

    #[test]
    fn bucket_paths_reserve_hidden_names_and_the_exact_log_layout() {
        for key in ["", "/a", "a/", "a//b", "a/.tmp", "a.obj/b", "a:b", "a\\b", "a\0b"] {
            assert!(relative(key).is_err(), "{key:?}");
        }
        assert_eq!(relative("keys/é/logs/item.objx").unwrap(), PathBuf::from("keys/é/logs/item.objx.obj"));
        let row = "0123456789abcdef0123456789abcdef";
        let column = "fedcba9876543210fedcba9876543210";
        let key = format!("keys/d/log/{row}/seg/{column}");
        for bad in [
            "keys/d/log".to_owned(), key.replace("/seg/", "/other/"), format!("{key}/tail"),
            key.replace('a', "A"), key.replace(row, "00"), format!("{key}0"),
        ] {
            assert!(relative(&bad).is_err(), "{bad}");
        }
        let mut path = relative(&key).unwrap();
        assert_eq!(path.file_name().unwrap(), "10.obj");
        path.set_extension("");
        let parent = path.parent().unwrap();
        assert_eq!(name_of(parent, "10").unwrap(), key);
        assert!(name_of(parent, "fg").is_err());
        assert!(name_of(parent.parent().unwrap(), "10").is_err());
    }

    #[test]
    fn locked_inventory_settles_each_matching_directory_once_per_walk() {
        use crate::durability::barriers;

        let dir = tempfile::tempdir().unwrap();
        let media = Publication { root: dir.path(), apple_sync: AppleSync::Fsync };
        let _lock = write_lock(media.root).unwrap();
        for name in ["a", "b", "c"] {
            let directory = media.root.join(name);
            fs::create_dir(&directory).unwrap();
            for i in 0..16 {
                fs::write(directory.join(format!("{i:02}.obj")), [0; 7]).unwrap();
            }
        }
        let before = barriers();
        media.sync_entry(&media.root.join("b/00.obj")).unwrap();
        let one = barriers() - before;
        assert!(one > 0);
        for _ in 0..2 {
            let before = barriers();
            let mut keys = BTreeMap::new();
            walk(&media, "", Some("a/15"), |key, len| { keys.insert(key, len); }).unwrap();
            assert_eq!(keys.len(), 32);
            assert_eq!(keys["b/00"], 7);
            assert_eq!(keys["c/15"], 7);
            assert_eq!(barriers() - before, 2 * one);
        }
        fs::create_dir_all(media.root.join("keys/d/log")).unwrap();
        fs::write(media.root.join("keys/d/log/00.obj"), []).unwrap();
        assert_eq!(walk(&media, "other/", None, |_, _| {}).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn replacement_compares_the_entire_previous_body_before_publication() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = FileBucket::new("test", dir.path(), AppleSync::Fsync, rtdb_effects::system::monotonic());
        let key = "deep/nested/item";
        let mut bytes = vec![7; 128 * 1024 + 1];
        let stale = tag(&bytes);
        *bytes.last_mut().unwrap() = 8;
        let body = Bytes::from(bytes);
        let current = bucket.put_if(key, body.clone(), Condition::Absent).await.unwrap();
        assert_eq!(current, tag(&body));
        assert!(matches!(bucket.put_if(key, Bytes::new(), Condition::Matches(stale)).await, Err(RegisterError::Lost)));
        assert_eq!(bucket.get(key).await.unwrap(), Some((body, current.clone())));
        let empty = bucket.put_if(key, Bytes::new(), Condition::Matches(current)).await.unwrap();
        assert_eq!(empty, tag(&[]));
        assert_eq!(bucket.put_if(key, Bytes::from_static(b"x"), Condition::Matches(empty)).await.unwrap(), tag(b"x"));
    }

    #[tokio::test]
    async fn independent_handles_compare_the_same_tag_and_list_in_name_order() {
        let dir = tempfile::tempdir().unwrap();
        let open = || FileBucket::new("test", dir.path(), AppleSync::Fsync, rtdb_effects::system::monotonic());
        let bucket = open();
        let data = Bytes::from_static(b"first");
        let key = format!("keys/d/log/{:032x}/seg/{:032x}", 4, 9);
        let tag = bucket.put_if(&key, data.clone(), Condition::Absent).await.unwrap();
        assert_eq!(open().get(&key).await.unwrap(), Some((data.clone(), tag.clone())));
        assert!(matches!(open().put_if(&key, data.clone(), Condition::Absent).await, Err(RegisterError::Lost)));
        open().put_if(&key, Bytes::new(), Condition::Matches(tag.clone())).await.unwrap();
        assert!(matches!(bucket.put_if(&key, data.clone(), Condition::Matches(tag)).await, Err(RegisterError::Lost)));
        bucket.put_if("keys/d/a", data, Condition::Absent).await.unwrap();
        let first = open().list_page("keys/d/", None, 1).await.unwrap();
        assert_eq!(first.entries, [("keys/d/a".to_owned(), Some(5))]);
        assert!(first.truncated);
        assert_eq!(bucket.list_page("keys/d/", Some("keys/d/a"), 1).await.unwrap().entries, [(key, Some(0))]);
        assert!(bucket.get("../outside").await.is_err());
    }
}
