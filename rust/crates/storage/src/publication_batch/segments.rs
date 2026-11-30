//! Publishes a group of staged checkpoint objects as segments: one for the objects that live as long as their data,
//! and one for the per-table blocks and the block catalog, which block GC removes together.

use std::{fs::{self, File}, io::{BufWriter, Read}, path::PathBuf};

use bytes::Bytes;

use crate::{AppleSync, Error, ObjectKey, Result, pack::{PackWriter, write_buffered_pack}, segments::{SegmentFile, Segments}, sync_file};

use super::{Directory, StagedObject};

/// Whether block GC removes `key` with its block: a per-table block file or the block catalog.
fn collected_with_block(key: &ObjectKey) -> bool {
    let key = key.as_str();
    (key.starts_with("blocks/") && !key.contains("/blocks/"))
        || key.strip_prefix("tables/").and_then(|rest| rest.split_once('/')).is_some_and(|(_, rest)| rest.starts_with("blocks/"))
}

enum Payload {
    File(tempfile::NamedTempFile),
    Bytes(Bytes),
}

impl Payload {
    fn reader(&self) -> Result<Box<dyn Read + '_>> {
        match self {
            Self::File(upload) => Ok(Box::new(File::open(upload.path()).map_err(|error| Error::io(upload.path(), error))?)),
            Self::Bytes(bytes) => Ok(Box::new(bytes.as_ref())),
        }
    }
}

pub(super) fn publish(root: &Directory, segments: &Segments, staged: Vec<StagedObject>, bytes: Vec<(ObjectKey, Bytes)>, policy: AppleSync) -> Result<()> {
    #[cfg(feature = "checkpoint-bench")]
    let started = std::time::Instant::now();
    let mut sync_ns = 0;
    let mut pack_ns = 0;
    #[cfg(feature = "checkpoint-bench")]
    let mut vectored_packs = 0;
    let _publishing = segments.publishing();
    let mut data = Vec::new();
    let mut collected = Vec::new();
    let files = staged.into_iter().map(|object| (object.key, Payload::File(object.upload)));
    for (key, payload) in files.chain(bytes.into_iter().map(|(key, bytes)| (key, Payload::Bytes(bytes)))) {
        if already_stored(root, segments, &key, &payload)? { continue; }
        if collected_with_block(&key) { collected.push((key, payload)) } else { data.push((key, payload)) }
    }
    #[cfg(feature = "checkpoint-bench")]
    let block = collected.iter().find_map(|(key, _)| {
        let name = key.as_str().strip_prefix("blocks/")?;
        rtdb_format::keys::block_index_from_key(name).ok()
    });
    let groups: Vec<_> = [data, collected].into_iter().filter(|group| !group.is_empty()).collect();
    if groups.is_empty() { return Ok(()); }

    let directory = segments.directory();
    fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
    let scratch = root.path.join(".tmp");
    // Each segment's bytes and name reach the device with ordinary syncs; one full flush at the end settles them all.
    let ordinary = if policy == AppleSync::Full { AppleSync::Fsync } else { policy };
    let mut written: Vec<(PathBuf, crate::pack::PackIndex)> = Vec::with_capacity(groups.len());
    let segment_directory = Directory::open(directory.clone())?;
    let result = (|| {
        for (position, group) in groups.into_iter().enumerate() {
            let (upload, index) = measure(&mut pack_ns, || {
                let mut upload = tempfile::NamedTempFile::new_in(&scratch).map_err(|error| Error::io(&scratch, error))?;
                if vectored_packing_enabled()
                    && let Some(members) = group.iter().map(|(key, payload)| match payload {
                        Payload::Bytes(bytes) => Some((key.as_str(), bytes.as_ref())),
                        Payload::File(_) => None,
                    }).collect::<Option<Vec<_>>>()
                {
                    let index = write_buffered_pack(upload.as_file_mut(), &members).map_err(|error| Error::io(upload.path(), error))?;
                    #[cfg(feature = "checkpoint-bench")]
                    { vectored_packs += 1; }
                    return Ok((upload, index));
                }
                let mut writer = PackWriter::new(BufWriter::new(upload));
                for (key, payload) in group {
                    writer.append(key.as_str(), &mut payload.reader()?).map_err(|error| Error::io(&directory, error))?;
                }
                let (buffered, index) = writer.finish().map_err(|error| Error::io(&directory, error))?;
                let upload = buffered.into_inner().map_err(|error| Error::io(&directory, error.into_error()))?;
                Ok::<_, Error>((upload, index))
            })?;
            // A segment's contents must reach the device before its name does.
            measure(&mut sync_ns, || crate::durability::order_before_later_writes(upload.as_file(), policy))
                .map_err(|error| Error::io(upload.path(), error))?;
            if position > 0 {
                // The block's L0 name must reach the device before the catalog name that refers to it.
                measure(&mut sync_ns, || crate::durability::order_before_later_writes(&segment_directory.file, policy))
                    .map_err(|error| Error::io(&directory, error))?;
            }
            let path = SegmentFile::first(&directory);
            upload.persist_noclobber(&path).map_err(|error| Error::io(&path, error.error))?;
            written.push((path, index));
        }
        if segments.root_unsynced() {
            measure(&mut sync_ns, || sync_file(&segment_directory.file, ordinary)).map_err(|error| Error::io(&directory, error))?;
            measure(&mut sync_ns, || sync_file(&root.file, policy)).map_err(|error| Error::io(&root.path, error))?;
            segments.note_root_synced();
        } else {
            measure(&mut sync_ns, || sync_file(&segment_directory.file, policy)).map_err(|error| Error::io(&directory, error))?;
        }
        segments.install(&written)
    })();
    if result.is_err() {
        for (path, _) in &written { let _ = fs::remove_file(path); }
    }
    #[cfg(feature = "checkpoint-bench")]
    if let Some(block) = block.filter(|_| result.is_ok()) {
        eprintln!("RTDB_CHECKPOINT_STORAGE {}", serde_json::json!({
            "block": block.0,
            "pack_ns": pack_ns,
            "sync_ns": sync_ns,
            "vectored_packs": vectored_packs,
            "storage_wall_ns": started.elapsed().as_nanos() as u64,
        }));
    }
    result
}

#[cfg(feature = "checkpoint-bench")]
fn vectored_packing_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("RTDB_BENCH_SEGMENT_WRITEV").as_deref() != Ok("false"))
}

#[cfg(not(feature = "checkpoint-bench"))]
fn vectored_packing_enabled() -> bool { true }

fn measure<T>(_elapsed_ns: &mut u64, operation: impl FnOnce() -> T) -> T {
    #[cfg(feature = "checkpoint-bench")]
    let started = std::time::Instant::now();
    let result = operation();
    #[cfg(feature = "checkpoint-bench")]
    { *_elapsed_ns += started.elapsed().as_nanos() as u64; }
    result
}

/// Whether `object`'s key already holds exactly its bytes, as a segment member or a file of its own; other bytes are a conflict.
fn already_stored(root: &Directory, segments: &Segments, key: &ObjectKey, payload: &Payload) -> Result<bool> {
    if let Some(member) = segments.open(key)? {
        return if member.same_as(&mut payload.reader()?)? { Ok(true) } else { Err(Error::ConflictingObject(key.to_string())) };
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
    use crate::ObjectKey;

    #[test]
    fn table_blocks_and_the_catalog_are_collected_with_their_block() {
        let key = |key: &str| ObjectKey::new(key).unwrap();
        assert!(collected_with_block(&key("blocks/b0a.binpb")));
        assert!(collected_with_block(&key("tables/public$docs/blocks/b0a.binpb")));
        assert!(!collected_with_block(&key("tables/public$docs/data/l00-rc-b0a.arrow")));
        assert!(!collected_with_block(&key("tables/public$docs/meta/l00-rc-b0a.arrow")));
    }
}
