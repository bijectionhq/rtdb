//! Local conditional objects for a process's key and register buckets.
//! Hold one file lock across observation, comparison, publication and directory sync.
//! A reader also settles an interrupted publication before reporting an object.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use bijection_effects::{Monotonic, run_offloaded};
use bijection_object_store::{Bucket, BucketEntries, BucketListPage, Condition, Objects, RegisterError, Tag, Versioning};
use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_blob::durable::{Barriers, Written, sync_entry};
use sha2::{Digest, Sha256};

use crate::{bucket_step, durability::{AppleSync, Publication}};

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
        let (Some(row), Some(segment), Some(column)) = (parts.next(), parts.next(), parts.next())
            else { return Err(invalid()); };
        if !bucket_step::log_pair(row.as_bytes(), segment == "seg", column.as_bytes(), parts.next().is_some()) {
            return Err(invalid());
        }
        let mut path = PathBuf::from("keys").join(scope).join("log");
        for byte in row.as_bytes().chunks_exact(2).chain(column.as_bytes().chunks_exact(2)) {
            path.push(std::str::from_utf8(byte).map_err(|_| invalid())?);
        }
        path.set_extension("obj");
        return Ok(path);
    }
    Ok(PathBuf::from(format!("{key}.obj")))
}

fn name_of(parts: &[String]) -> io::Result<String> {
    match parts {
        [keys, scope, log, digits @ ..] if bucket_step::log_prefix(keys == "keys", log == "log") => {
            let pairs = digits.iter().all(|s| bucket_step::hex(s.as_bytes(), 2));
            let mid = bucket_step::log_midpoint(digits.len(), pairs).ok_or_else(invalid)?;
            let (row, column) = digits.split_at(mid);
            Ok(format!("keys/{scope}/log/{}/seg/{}", row.concat(), column.concat()))
        }
        _ => Ok(parts.join("/")),
    }
}

fn lock(root: &Path) -> io::Result<File> {
    fs::create_dir_all(root)?;
    let file = File::options().create(true).truncate(false).read(true).write(true).open(root.join(".lock"))?;
    file.lock()?;
    Ok(file)
}

fn announce(mut lock: &File) -> io::Result<()> {
    let count = match lock.metadata()?.len() {
        0 => 0,
        8 => {
            let mut raw = [0; 8];
            lock.read_exact(&mut raw)?;
            u64::from_be_bytes(raw)
        }
        _ => return Err(invalid()),
    };
    lock.rewind()?;
    lock.write_all(&count.checked_add(1).ok_or_else(invalid)?.to_be_bytes())
}

fn read(media: &Publication<'_>, file: &Path) -> io::Result<Option<(Bytes, Tag)>> {
    match fs::read(file) {
        Ok(bytes) => {
            media.sync_entry(file)?;
            let current = tag(&bytes);
            Ok(Some((Bytes::from(bytes), current)))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

impl FileBucket {
    pub fn new(name: &str, root: impl Into<PathBuf>, policy: AppleSync, clock: Arc<dyn Monotonic>) -> Self {
        Self { name: name.to_owned(), root: root.into(), policy, clock }
    }

    fn access<'a, T: Send + 'static>(
        &'a self, work: impl FnOnce(Publication<'_>, &File) -> Result<T, RegisterError> + Send + 'static,
    ) -> BoxFuture<'a, Result<T, RegisterError>> {
        let root = self.root.clone();
        let apple_sync = self.policy;
        Box::pin(async move {
            run_offloaded(self.clock.as_ref(), move || {
                let exclusion = lock(&root).map_err(failed)?;
                sync_entry(&root, apple_sync.into()).map_err(failed)?;
                work(Publication { root: &root, apple_sync }, &exclusion)
            }).await
        })
    }
}

impl Objects for FileBucket {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        let path = relative(key);
        self.access(move |media, _| read(&media, &media.root.join(path.map_err(failed)?)).map_err(failed))
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        let path = relative(key);
        self.access(move |media, lock| {
            let live = media.root.join(path.map_err(failed)?);
            let current = read(&media, &live).map_err(failed)?;
            if !condition.holds(current.as_ref().map(|(_, tag)| tag)) { return Err(RegisterError::Lost); }
            let parent = live.parent().ok_or_else(|| failed(invalid()))?;
            fs::create_dir_all(parent).map_err(failed)?;
            // The same staging name is reclaimed on every replacement, including a tombstone.
            let leaf = live.file_name().and_then(|s| s.to_str()).ok_or_else(|| failed(invalid()))?;
            let staged = parent.join(format!(".{leaf}.tmp"));
            match fs::remove_file(&staged) {
                Ok(()) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(failed(error)),
            }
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
            announce(lock).map_err(failed)?;
            let published = synced.publish().map_err(|_| RegisterError::Ambiguous)?;
            published.settle().map_err(|_| RegisterError::Ambiguous)?;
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
        self.access(move |media, _| {
            bijection_object_store::bucket_rules::check_page(limit, "zero bucket page limit")?;
            let mut entries = BTreeMap::new();
            let mut pending = vec![(media.root.to_owned(), Vec::<String>::new())];
            while let Some((directory, parts)) = pending.pop() {
                for item in fs::read_dir(directory).map_err(failed)? {
                    let item = item.map_err(failed)?;
                    let name = item.file_name().into_string().map_err(|_| failed(invalid()))?;
                    if name.starts_with('.') { continue; }
                    let mut path = parts.clone();
                    let kind = item.file_type().map_err(failed)?;
                    if kind.is_dir() {
                        path.push(name);
                        pending.push((item.path(), path));
                    } else if kind.is_file() {
                        let Some(leaf) = name.strip_suffix(".obj") else { continue };
                        path.push(leaf.to_owned());
                        let key = name_of(&path).map_err(failed)?;
                        if !key.starts_with(&prefix) || after.as_ref().is_some_and(|prior| key <= *prior) { continue; }
                        media.sync_entry(&item.path()).map_err(failed)?;
                        entries.insert(key, Some(item.metadata().map_err(failed)?.len()));
                        if entries.len() > limit.saturating_add(1) { entries.pop_last(); }
                    } else {
                        return Err(failed(invalid()));
                    }
                }
            }
            let truncated = entries.len() > limit;
            Ok(BucketListPage { entries: entries.into_iter().take(limit).collect(), truncated })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let mut parts: Vec<_> = path.iter().map(|s| s.to_str().unwrap().to_owned()).collect();
        assert_eq!(name_of(&parts).unwrap(), key);
        *parts.last_mut().unwrap() = "fg".to_owned();
        assert!(name_of(&parts).is_err());
        parts.pop();
        assert!(name_of(&parts).is_err());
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
