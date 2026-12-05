//! Publishes a group of staged checkpoint objects as segments: one for the objects that live as long as their data,
//! and one for the per-table blocks and the block catalog, which block GC removes together.

use std::{fs::{self, File}, io::{BufWriter, Read}, path::PathBuf};

use bytes::Bytes;
use rtdb_budget::runtime::HostClock;
#[cfg(feature = "checkpoint-bench")]
use tokio::sync::{Semaphore, SemaphorePermit};

use rtdb_unit_store::{AppleSync, pack::{PackWriter, write_buffered_pack}, sync_file};
use crate::segments::{SegmentFile, Segments};
use rtdb_store::{error::Error, key::ObjectKey, error::Result};

use super::{Directory, StagedObject};

#[cfg(feature = "checkpoint-bench")]
pub(super) struct PublicationAdmission<'a> {
    _permit: SemaphorePermit<'a>,
    waited_ns: u64,
}

#[cfg(feature = "checkpoint-bench")]
impl<'a> PublicationAdmission<'a> {
    async fn acquire(slots: &'a Semaphore, clock: &dyn HostClock) -> Result<Self> {
        let started = clock.steady_now();
        let permit = slots.acquire().await.map_err(|error| Error::Task(error.to_string()))?;
        Ok(Self { _permit: permit, waited_ns: clock.steady_now().saturating_duration_since(started).as_nanos() as u64 })
    }
}

#[cfg(feature = "checkpoint-bench")]
pub(super) async fn admit_publication(clock: &dyn HostClock) -> Result<Option<PublicationAdmission<'static>>> {
    static SLOTS: std::sync::OnceLock<std::result::Result<Option<Semaphore>, &'static str>> = std::sync::OnceLock::new();
    let slots = SLOTS.get_or_init(|| {
        let limit = match std::env::var("RTDB_BENCH_SEGMENT_PUBLISHERS") {
            Ok(value) => value.parse::<usize>().ok(),
            Err(std::env::VarError::NotPresent) => Some(0),
            Err(std::env::VarError::NotUnicode(_)) => None,
        };
        match limit {
            Some(0) => Ok(None),
            Some(limit) if limit <= Semaphore::MAX_PERMITS => Ok(Some(Semaphore::new(limit))),
            _ => Err("RTDB_BENCH_SEGMENT_PUBLISHERS must be a nonnegative semaphore capacity"),
        }
    }).as_ref().map_err(|error| Error::Task((*error).into()))?;
    match slots {
        Some(slots) => Ok(Some(PublicationAdmission::acquire(slots, clock).await?)),
        None => Ok(None),
    }
}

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

#[derive(Default)]
#[cfg_attr(feature = "checkpoint-bench", derive(serde::Serialize))]
struct PublicationTiming {
    lock_wait_ns: u64,
    member_checks_ns: u64,
    directory_setup_ns: u64,
    pack_ns: u64,
    payload_ordering_ns: u64,
    namespace_ordering_ns: u64,
    install_names_ns: u64,
    initial_directory_sync_ns: u64,
    final_sync_ns: u64,
    install_index_ns: u64,
}

#[cfg(feature = "checkpoint-bench")]
impl PublicationTiming {
    fn sync_ns(&self) -> u64 {
        self.payload_ordering_ns + self.namespace_ordering_ns
            + self.initial_directory_sync_ns + self.final_sync_ns
    }
}

pub(super) fn publish(
    root: &Directory, segments: &Segments, staged: Vec<StagedObject>, bytes: Vec<(ObjectKey, Bytes)>, policy: AppleSync,
    clock: &dyn HostClock,
    #[cfg(feature = "checkpoint-bench")] admission: Option<PublicationAdmission<'_>>,
) -> Result<()> {
    #[cfg(feature = "checkpoint-bench")]
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    #[cfg(feature = "checkpoint-bench")]
    let origin = ORIGIN.get_or_init(|| clock.steady_now());
    #[cfg(feature = "checkpoint-bench")]
    let started = clock.steady_now();
    let mut timing = PublicationTiming::default();
    #[cfg(feature = "checkpoint-bench")]
    let mut vectored_packs = 0;
    let _publishing = measure(clock, &mut timing.lock_wait_ns, || segments.publishing());
    #[cfg(feature = "checkpoint-bench")]
    let publish_entered_ns = clock.steady_now().saturating_duration_since(*origin).as_nanos() as u64;
    let mut data = Vec::new();
    let mut collected = Vec::new();
    let files = staged.into_iter().map(|object| (object.key, Payload::File(object.upload)));
    for (key, payload) in files.chain(bytes.into_iter().map(|(key, bytes)| (key, Payload::Bytes(bytes)))) {
        if measure(clock, &mut timing.member_checks_ns, || already_stored(root, segments, &key, &payload))? { continue; }
        if collected_with_block(&key) { collected.push((key, payload)) } else { data.push((key, payload)) }
    }
    #[cfg(feature = "checkpoint-bench")]
    let block = collected.iter().find_map(|(key, _)| key.as_str().strip_prefix("blocks/").map(str::to_owned));
    let groups: Vec<_> = [data, collected].into_iter().filter(|group| !group.is_empty()).collect();
    if groups.is_empty() { return Ok(()); }

    let directory = segments.directory();
    measure(clock, &mut timing.directory_setup_ns, || fs::create_dir_all(&directory))
        .map_err(|error| Error::io(&directory, error))?;
    let scratch = root.path.join(".tmp");
    // Each segment's bytes and name reach the device with ordinary syncs; one full flush at the end settles them all.
    let ordinary = if policy == AppleSync::Full { AppleSync::Fsync } else { policy };
    let mut written: Vec<(PathBuf, rtdb_unit_store::pack::PackIndex)> = Vec::with_capacity(groups.len());
    let segment_directory = measure(clock, &mut timing.directory_setup_ns, || Directory::open(directory.clone()))?;
    let result = (|| {
        for (position, group) in groups.into_iter().enumerate() {
            let (upload, index) = measure(clock, &mut timing.pack_ns, || {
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
            measure(clock, &mut timing.payload_ordering_ns, || rtdb_unit_store::durability::order_before_later_writes(upload.as_file(), policy))
                .map_err(|error| Error::io(upload.path(), error))?;
            if position > 0 {
                // The block's L0 name must reach the device before the catalog name that refers to it.
                measure(clock, &mut timing.namespace_ordering_ns, || rtdb_unit_store::durability::order_before_later_writes(&segment_directory.file, policy))
                    .map_err(|error| Error::io(&directory, error))?;
            }
            let path = measure(clock, &mut timing.install_names_ns, || {
                let path = SegmentFile::first(&directory);
                upload.persist_noclobber(&path).map_err(|error| Error::io(&path, error.error))?;
                Ok::<_, Error>(path)
            })?;
            written.push((path, index));
        }
        if segments.root_unsynced() {
            measure(clock, &mut timing.initial_directory_sync_ns, || sync_file(&segment_directory.file, ordinary))
                .map_err(|error| Error::io(&directory, error))?;
            measure(clock, &mut timing.final_sync_ns, || sync_file(&root.file, policy))
                .map_err(|error| Error::io(&root.path, error))?;
            segments.note_root_synced();
        } else {
            measure(clock, &mut timing.final_sync_ns, || sync_file(&segment_directory.file, policy))
                .map_err(|error| Error::io(&directory, error))?;
        }
        measure(clock, &mut timing.install_index_ns, || segments.install(&written))
    })();
    if result.is_err() {
        for (path, _) in &written { let _ = fs::remove_file(path); }
    }
    #[cfg(feature = "checkpoint-bench")]
    if let Some(block) = block.filter(|_| result.is_ok()) {
        let storage_wall_ns = clock.steady_now().saturating_duration_since(started).as_nanos() as u64;
        eprintln!("RTDB_CHECKPOINT_STORAGE {}", serde_json::json!({
            "block": block,
            "pack_ns": timing.pack_ns,
            "sync_ns": timing.sync_ns(),
            "phases": &timing,
            "vectored_packs": vectored_packs,
            "publication_queue_ns": admission.as_ref().map_or(0, |admission| admission.waited_ns),
            "storage_started_ns": started.duration_since(*origin).as_nanos() as u64,
            "publish_entered_ns": publish_entered_ns,
            "storage_wall_ns": storage_wall_ns,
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

fn measure<T>(_clock: &dyn HostClock, _elapsed_ns: &mut u64, operation: impl FnOnce() -> T) -> T {
    #[cfg(feature = "checkpoint-bench")]
    let started = _clock.steady_now();
    let result = operation();
    #[cfg(feature = "checkpoint-bench")]
    { *_elapsed_ns += _clock.steady_now().saturating_duration_since(started).as_nanos() as u64; }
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
    use rtdb_store::key::ObjectKey;

    #[test]
    fn table_blocks_and_the_catalog_are_collected_with_their_block() {
        let key = |key: &str| ObjectKey::new(key).unwrap();
        assert!(collected_with_block(&key("blocks/b0a.binpb")));
        assert!(collected_with_block(&key("tables/public$docs/blocks/b0a.binpb")));
        assert!(!collected_with_block(&key("tables/public$docs/data/l00-rc-b0a.arrow")));
        assert!(!collected_with_block(&key("tables/public$docs/meta/l00-rc-b0a.arrow")));
    }

    #[cfg(feature = "checkpoint-bench")]
    #[tokio::test]
    async fn segment_publication_waits_for_a_free_slot() {
        use std::{future::{Future, poll_fn}, pin::pin, task::Poll};

        let slots = super::Semaphore::new(2);
        let first = super::PublicationAdmission::acquire(&slots, &rtdb_testkit::TestHostClock).await.unwrap();
        let second = super::PublicationAdmission::acquire(&slots, &rtdb_testkit::TestHostClock).await.unwrap();
        let mut queued = pin!(super::PublicationAdmission::acquire(&slots, &rtdb_testkit::TestHostClock));
        assert!(poll_fn(|cx| Poll::Ready(queued.as_mut().poll(cx).is_pending())).await);
        drop(first);
        let third = queued.await.unwrap();
        assert_eq!(slots.available_permits(), 0);
        drop((second, third));
        assert_eq!(slots.available_permits(), 2);
    }

    #[cfg(feature = "checkpoint-bench")]
    #[test]
    fn checkpoint_segment_timing_sums_only_durability_calls() {
        let timing = super::PublicationTiming {
            payload_ordering_ns: 7,
            namespace_ordering_ns: 11,
            initial_directory_sync_ns: 5,
            final_sync_ns: 23,
            install_names_ns: 80,
            install_index_ns: 100,
            ..Default::default()
        };
        assert_eq!(timing.sync_ns(), 46);
        let phases = serde_json::to_value(timing).unwrap();
        assert_eq!(phases["install_names_ns"], 80);
        assert_eq!(phases["final_sync_ns"], 23);
    }
}
