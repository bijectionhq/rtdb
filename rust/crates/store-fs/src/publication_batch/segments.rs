//! Publishes a group of staged checkpoint objects as segments using the single vectored write path
//! (Pass L §3.2, Decision 16 — streaming segment path and `checkpoint-bench` / `RTDB_BENCH_*` switches deleted).

use std::{fs::{self, File}, io::Read, path::PathBuf};

use bytes::Bytes;
use rtdb_blob::{error::Error, error::Result, key::ObjectKey};
use rtdb_budget::runtime::HostClock;
use rtdb_unit_store::{AppleSync, pack::write_buffered_pack, sync_file};

use crate::segments::{SegmentFile, Segments};

use super::{Directory, StagedObject};

/// Whether block GC removes `key` with its block: a per-table block file or the block catalog.
fn collected_with_block(key: &ObjectKey) -> bool {
    let key = key.as_str();
    (key.starts_with("blocks/") && !key.contains("/blocks/"))
        || key
            .strip_prefix("tables/")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(_, rest)| rest.starts_with("blocks/"))
}

enum Payload {
    File(tempfile::NamedTempFile),
    Bytes(Bytes),
}

impl Payload {
    fn reader(&self) -> Result<Box<dyn Read + '_>> {
        match self {
            Self::File(upload) => {
                Ok(Box::new(File::open(upload.path()).map_err(|error| Error::io(upload.path(), error))?))
            }
            Self::Bytes(bytes) => Ok(Box::new(bytes.as_ref())),
        }
    }

    fn into_bytes(self) -> Result<Bytes> {
        match self {
            Self::Bytes(bytes) => Ok(bytes),
            Self::File(upload) => {
                let bytes = fs::read(upload.path()).map_err(|error| Error::io(upload.path(), error))?;
                Ok(Bytes::from(bytes))
            }
        }
    }
}

pub(super) fn publish(
    root: &Directory,
    segments: &Segments,
    staged: Vec<StagedObject>,
    bytes: Vec<(ObjectKey, Bytes)>,
    policy: AppleSync,
    _clock: &dyn HostClock,
) -> Result<()> {
    let _publishing = segments.publishing();
    let mut data = Vec::new();
    let mut collected = Vec::new();
    let files = staged.into_iter().map(|object| (object.key, Payload::File(object.upload)));
    for (key, payload) in files.chain(bytes.into_iter().map(|(key, bytes)| (key, Payload::Bytes(bytes)))) {
        if already_stored(root, segments, &key, &payload)? {
            continue;
        }
        let body = payload.into_bytes()?;
        if collected_with_block(&key) {
            collected.push((key, body));
        } else {
            data.push((key, body));
        }
    }
    let groups: Vec<_> = [data, collected].into_iter().filter(|group| !group.is_empty()).collect();
    if groups.is_empty() {
        return Ok(());
    }

    let directory = segments.directory();
    fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
    let scratch = root.path.join(".tmp");
    let ordinary = if policy == AppleSync::Full { AppleSync::Fsync } else { policy };
    let mut written: Vec<(PathBuf, rtdb_unit_store::pack::PackIndex)> = Vec::with_capacity(groups.len());
    let segment_directory = Directory::open(directory.clone())?;
    let result = (|| {
        for (position, group) in groups.into_iter().enumerate() {
            let mut upload = tempfile::NamedTempFile::new_in(&scratch).map_err(|error| Error::io(&scratch, error))?;
            let members: Vec<(&str, &[u8])> = group.iter().map(|(k, b)| (k.as_str(), b.as_ref())).collect();
            let index = write_buffered_pack(upload.as_file_mut(), &members)
                .map_err(|error| Error::io(upload.path(), error))?;
            rtdb_unit_store::durability::order_before_later_writes(upload.as_file(), policy)
                .map_err(|error| Error::io(upload.path(), error))?;
            if position > 0 {
                rtdb_unit_store::durability::order_before_later_writes(&segment_directory.file, policy)
                    .map_err(|error| Error::io(&directory, error))?;
            }
            let path = SegmentFile::first(&directory);
            upload.persist_noclobber(&path).map_err(|error| Error::io(&path, error.error))?;
            written.push((path, index));
        }
        if segments.root_unsynced() {
            sync_file(&segment_directory.file, ordinary).map_err(|error| Error::io(&directory, error))?;
            sync_file(&root.file, policy).map_err(|error| Error::io(&root.path, error))?;
            segments.mark_root_synced();
        } else {
            sync_file(&segment_directory.file, policy).map_err(|error| Error::io(&directory, error))?;
        }
        for (path, index) in &written {
            segments.install(path.clone(), index.clone());
        }
        Ok(())
    })();
    if result.is_err() {
        for (path, _) in &written {
            let _ = fs::remove_file(path);
        }
    }
    result
}

fn already_stored(root: &Directory, segments: &Segments, key: &ObjectKey, payload: &Payload) -> Result<bool> {
    if let Some(member) = segments.open(key)? {
        return if member.same_as(&mut payload.reader()?)? {
            Ok(true)
        } else {
            Err(Error::ConflictingObject(key.to_string()))
        };
    }
    let path = root.path.join(key.as_str());
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(Error::io(&path, error)),
    };
    if crate::segments::same_streams(&mut file, &mut payload.reader()?).map_err(|error| Error::io(&path, error))? {
        Ok(true)
    } else {
        Err(Error::ConflictingObject(key.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::collected_with_block;
    use rtdb_blob::key::ObjectKey;

    #[test]
    fn table_blocks_and_the_catalog_are_collected_with_their_block() {
        let key = |key: &str| ObjectKey::new(key).unwrap();
        assert!(collected_with_block(&key("blocks/b0a.binpb")));
        assert!(collected_with_block(&key("tables/public$docs/blocks/b0a.binpb")));
        assert!(!collected_with_block(&key("tables/public$docs/data/l00-rc-b0a.arrow")));
        assert!(!collected_with_block(&key("tables/public$docs/meta/l00-rc-b0a.arrow")));
    }
}
