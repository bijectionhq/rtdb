use std::{
    collections::BTreeSet,
    fs::{self, File},
    future::Future,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;

use rtdb_store::{error::Error, key::ObjectKey, error::Result};
use crate::LocalStore;

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
use rtdb_unit_store::{AppleSync, sync_file};

#[cfg(target_vendor = "apple")]
mod apple;
#[cfg(target_os = "linux")]
mod linux;
mod segments;

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
const MAX_STAGED_FILES: usize = 128;

/// A checkpoint's private staging files and unfinished publication groups.
pub struct LocalPublicationBatch<'a> {
    store: &'a LocalStore,
    root: Arc<Directory>,
    scratch: PathBuf,
    pending: Option<Vec<StagedObject>>,
    segment_bytes: Vec<(ObjectKey, Bytes)>,
    segmented: bool,
    terminal_name: fn(&str) -> bool,
    #[cfg(target_vendor = "apple")]
    preceding: Option<apple::InstalledPhase>,
    _admission: rtdb_unit_store::io_region::IoAdmission,
    capacity: usize,
}

/// A writable staging file that can be registered after its writer finishes.
pub struct PreparedLocalObject<'batch, 'store> {
    batch: &'batch mut LocalPublicationBatch<'store>,
    object: StagedObject,
}

impl PreparedLocalObject<'_, '_> {
    /// Borrows the staging handle while it belongs to this writer.
    pub fn file(&self) -> &File {
        self.object.upload.as_file()
    }

    /// Registers the completed bytes after the caller closes all duplicate handles.
    pub fn stage(self) {
        self.batch.pending.as_mut().expect("writer belongs to an open batch").push(self.object);
    }
}

struct StagedObject {
    key: ObjectKey,
    path: PathBuf,
    upload: tempfile::NamedTempFile,
}

struct Directory {
    path: PathBuf,
    file: File,
}

impl Directory {
    fn open(path: PathBuf) -> Result<Self> {
        let file = rtdb_store::open_for_sync(&path).map_err(|error| Error::io(&path, error))?;
        Ok(Self { path, file })
    }
}

impl<'a> LocalPublicationBatch<'a> {
    pub(crate) async fn open(store: &'a LocalStore, segmented: bool, terminal_name: fn(&str) -> bool) -> Result<Option<Self>> {
        let Some(capacity) = staging_capacity() else { return Ok(None); };
        let admission = store.io_region().admit()?;
        let path = store.root().to_path_buf();
        let (root, scratch) = store.io_region().run(move || {
            let root = Directory::open(path)?;
            let scratch = root.path.join(".tmp");
            fs::create_dir_all(&scratch).map_err(|error| Error::io(&scratch, error))?;
            Ok((Arc::new(root), scratch))
        }).await?;
        Ok(Some(Self {
            store, root, scratch, capacity, pending: Some(Vec::new()), segment_bytes: Vec::new(), segmented, terminal_name, _admission: admission,
            #[cfg(target_vendor = "apple")]
            preceding: None,
        }))
    }

    /// Allocates a private file, publishing earlier staged objects first when the group is full.
    pub async fn prepare_file(&mut self, key: ObjectKey) -> Result<PreparedLocalObject<'_, 'a>> {
        let object = self.new_staged_file(key).await?;
        Ok(PreparedLocalObject { batch: self, object })
    }

    /// Stages a complete byte object under an immutable checkpoint dependency key.
    pub async fn stage_bytes(&mut self, key: ObjectKey, bytes: Bytes) -> Result<()> {
        if self.segmented {
            return self.stage_segment_bytes([(key, bytes)]);
        }
        let mut object = self.new_staged_file(key).await?;
        object.upload.write_all(&bytes).map_err(|error| Error::io(object.upload.path(), error))?;
        self.pending.as_mut().expect("staged file belongs to an open batch").push(object);
        Ok(())
    }

    /// Stages segment members and retains their backing allocations through publication.
    pub fn stage_segment_bytes(&mut self, objects: impl IntoIterator<Item = (ObjectKey, Bytes)>) -> Result<()> {
        self.pending_files()?;
        if !self.segmented { return Err(Error::Task("Checkpoint batch has no segment writer".into())); }
        let objects: Vec<_> = objects.into_iter().collect();
        if let Some((key, _)) = objects.iter().find(|(key, _)| (self.terminal_name)(key.as_str())) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        self.segment_bytes.extend(objects);
        Ok(())
    }

    /// Allocates and fills groups on scoped workers, then registers them together.
    /// A capacity miss or a writer returning no value leaves every group private.
    pub async fn stage_parallel_files<T: Send + 'static>(
        &mut self, groups: Vec<Vec<ObjectKey>>,
        fill: impl Fn(usize, &[&File]) -> rtdb_value::error::Result<Option<T>> + Send + Sync + 'static,
    ) -> rtdb_value::error::Result<Option<Vec<T>>> {
        const MAX_WORKERS: usize = 8;
        let count = groups.iter().map(Vec::len).sum();
        if groups.len() > MAX_WORKERS || !self.can_stage(count, groups.iter().flatten())? {
            return Ok(None);
        }
        let root = Arc::clone(&self.root);
        let scratch = self.scratch.clone();
        let groups = self.store.io_region().run(move || {
            std::thread::scope(|scope| {
                let mut workers = Vec::with_capacity(groups.len());
                for (index, keys) in groups.into_iter().enumerate() {
                    let root = &root;
                    let scratch = &scratch;
                    let fill = &fill;
                    let worker = std::thread::Builder::new().spawn_scoped(scope, move || {
                        let directory = Self::worker_scratch(scratch, index)?;
                        let staged = keys.into_iter().map(|key| Self::allocate_file(&root.path, &directory, key))
                            .collect::<Result<Vec<_>>>()?;
                        let files = staged.iter().map(|object| object.upload.as_file()).collect::<Vec<_>>();
                        let filled = fill(index, &files);
                        Ok((staged, filled))
                    }).map_err(|error| Error::io(scratch, error))?;
                    workers.push(worker);
                }
                workers.into_iter().map(|worker| {
                    worker.join().map_err(|_| Error::Task("Checkpoint staging worker panicked".into()))?
                }).collect::<Result<Vec<_>>>()
            })
        }).await?;
        let mut files = Vec::with_capacity(count);
        let mut values = Vec::with_capacity(groups.len());
        let mut complete = true;
        for (staged, filled) in groups {
            if let Some(value) = filled? {
                files.extend(staged);
                values.push(value);
            } else {
                complete = false;
            }
        }
        if !complete { return Ok(None); }
        self.pending.as_mut().expect("staged files belong to an open batch").extend(files);
        Ok(Some(values))
    }

    /// Fills the next phase's private files while the current phase installs its names.
    /// A capacity miss leaves the current phase open.
    pub async fn stage_next_files<T: Send + 'static>(
        &mut self, keys: Vec<ObjectKey>,
        fill: impl FnOnce(&[&File]) -> rtdb_value::error::Result<T> + Send + 'static,
    ) -> rtdb_value::error::Result<Option<T>> {
        if !self.can_stage(keys.len(), keys.iter())? {
            return Ok(None);
        }
        let root = Arc::clone(&self.root);
        let scratch = self.scratch.clone();
        let io = Arc::clone(self.store.io_region());
        let fill_group = async move {
            io.run(move || {
                let staged = Self::allocate_files(&root.path, &scratch, keys)?;
                let files = staged.iter().map(|object| object.upload.as_file()).collect::<Vec<_>>();
                let filled = fill(&files);
                Ok((staged, filled))
            }).await
        };
        let (staged, filled) = self.finish_phase(fill_group).await??;
        let filled = filled?;
        self.pending.as_mut().expect("staged files belong to an open batch").extend(staged);
        Ok(Some(filled))
    }

    fn can_stage<'key>(&self, count: usize, mut keys: impl Iterator<Item = &'key ObjectKey>) -> Result<bool> {
        let occupied = self.pending_files()?.len() + self.preceding_file_count();
        if count > self.capacity - occupied { return Ok(false); }
        if let Some(key) = keys.find(|key| (self.terminal_name)(key.as_str())) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        Ok(true)
    }

    async fn new_staged_file(&mut self, key: ObjectKey) -> Result<StagedObject> {
        if (self.terminal_name)(key.as_str()) {
            return Err(Error::InvalidKey(key.to_string()));
        }
        if self.pending_files()?.len() + self.preceding_file_count() == self.capacity { self.flush().await?; }
        let _admission = self.store.io_region().admit()?;
        Self::allocate_file(&self.root.path, &self.scratch, key)
    }

    fn allocate_file(root: &Path, scratch: &Path, key: ObjectKey) -> Result<StagedObject> {
        let upload = tempfile::NamedTempFile::new_in(scratch).map_err(|error| Error::io(scratch, error))?;
        Ok(StagedObject { path: root.join(key.as_str()), key, upload })
    }

    fn worker_scratch(scratch: &Path, index: usize) -> Result<PathBuf> {
        let directory = scratch.join(format!("checkpoint-staging-{index}"));
        fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
        Ok(directory)
    }

    fn allocate_files(root: &Path, scratch: &Path, keys: Vec<ObjectKey>) -> Result<Vec<StagedObject>> {
        #[cfg(target_vendor = "apple")]
        if keys.len() >= 16 {
            const WORKERS: usize = 4;
            return std::thread::scope(|scope| {
                let mut workers = Vec::with_capacity(WORKERS);
                let keys_per_worker = keys.len().div_ceil(WORKERS);
                for (index, keys) in keys.chunks(keys_per_worker).enumerate() {
                    let worker = std::thread::Builder::new().spawn_scoped(scope, move || {
                        let directory = Self::worker_scratch(scratch, index)?;
                        keys.iter().cloned().map(|key| Self::allocate_file(root, &directory, key))
                            .collect::<Result<Vec<_>>>()
                    }).map_err(|error| Error::io(scratch, error))?;
                    workers.push(worker);
                }
                let mut staged = Vec::with_capacity(keys.len());
                for worker in workers {
                    staged.extend(worker.join()
                        .map_err(|_| Error::Task("Checkpoint staging worker panicked".into()))??);
                }
                Ok(staged)
            });
        }
        keys.into_iter().map(|key| Self::allocate_file(root, scratch, key)).collect()
    }

    /// Whether a phase can share a durability barrier with the next phase.
    pub fn can_defer_phases(&self) -> bool {
        cfg!(target_vendor = "apple") && self.store.apple_sync() == rtdb_unit_store::AppleSync::Full
    }

    /// Installs the staged names while preparing the next phase's private bytes.
    /// The next phase must complete the preceding namespace barrier before it installs names.
    /// A segment batch keeps the phase staged for publication with the next.
    pub async fn finish_phase<T>(&mut self, prepare: impl Future<Output = T>) -> Result<T> {
        if self.segmented {
            self.pending_files()?;
            return Ok(prepare.await);
        }
        #[cfg(target_vendor = "apple")]
        if self.can_defer_phases() {
            if self.pending_files()?.is_empty() {
                return Ok(prepare.await);
            }
            let files = self.pending.take().expect("checked that the batch is open");
            let preceding = self.preceding.take();
            let root = Arc::clone(&self.root);
            let policy = self.store.apple_sync();
            let (installed, prepared) = tokio::join!(self.store.io_region().run(move || {
                apple::install_phase(&root, preceding, files, policy)
            }), prepare);
            self.preceding = Some(installed?);
            self.pending = Some(Vec::new());
            return Ok(prepared);
        }
        self.flush().await?;
        Ok(prepare.await)
    }

    /// Makes the last group durable and releases its staging admission.
    pub async fn finish(mut self) -> Result<()> {
        self.flush().await
    }

    /// Makes staged contents durable before exposing their names, then synchronizes those names.
    /// A caller that receives an error must abandon its checkpoint attempt.
    pub async fn flush(&mut self) -> Result<()> {
        if self.pending_files()?.is_empty() && self.segment_bytes.is_empty() && self.preceding_file_count() == 0 { return Ok(()); }
        let pending = self.pending.take().expect("checked that the batch is open");
        let root = Arc::clone(&self.root);
        let policy = self.store.apple_sync();
        if self.segmented {
            let store_segments = Arc::clone(self.store.segments());
            let clock = self.store.clock();
            let bytes = std::mem::take(&mut self.segment_bytes);
            #[cfg(feature = "checkpoint-bench")]
            let admission = segments::admit_publication(clock).await?;
            self.store.io_region().run(move || segments::publish(
                &root, &store_segments, pending, bytes, policy, clock,
                #[cfg(feature = "checkpoint-bench")]
                admission,
            )).await?;
            self.pending = Some(Vec::new());
            return Ok(());
        }
        #[cfg(target_vendor = "apple")]
        let preceding = self.preceding.take();
        self.store.io_region().run(move || {
            #[cfg(target_vendor = "apple")]
            return apple::finish(&root, preceding, pending, policy);
            #[cfg(not(target_vendor = "apple"))]
            {
                let directories = open_destination_directories(&root.path, &pending)?;
                #[cfg(target_os = "linux")]
                linux::sync_payloads(&pending, policy)?;
                #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
                sync_each_payload(&pending, policy)?;

                for staged in pending {
                    crate::local::install_local_file(staged.upload, &staged.path, &staged.key)?;
                }

                #[cfg(target_os = "linux")]
                return linux::sync_directories(&directories, policy);
                #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
                sync_each_directory(&directories, policy)
            }
        }).await?;
        self.pending = Some(Vec::new());
        Ok(())
    }

    fn preceding_file_count(&self) -> usize {
        #[cfg(target_vendor = "apple")]
        return self.preceding.as_ref().map_or(0, |phase| phase.object_count);
        #[cfg(not(target_vendor = "apple"))]
        0
    }

    fn pending_files(&self) -> Result<&[StagedObject]> {
        self.pending.as_deref().ok_or_else(|| Error::Task("Checkpoint publication group failed or was cancelled".into()))
    }
}

fn open_destination_directories(root: &Path, pending: &[StagedObject]) -> Result<Vec<Directory>> {
    let mut paths = BTreeSet::new();
    for object in pending {
        let parent = object.path.parent().expect("staged object is under the store root");
        fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
        for dir in parent.ancestors() {
            paths.insert(dir);
            if dir == root { break; }
        }
    }
    let mut paths: Vec<_> = paths.into_iter().collect();
    paths.sort_by_cached_key(|path| std::cmp::Reverse(path.components().count()));
    paths.into_iter().map(|path| Directory::open(path.to_path_buf())).collect()
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
fn sync_each_payload(pending: &[StagedObject], policy: AppleSync) -> Result<()> {
    for staged in pending {
        sync_file(staged.upload.as_file(), policy).map_err(|error| Error::io(staged.upload.path(), error))?;
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
fn sync_each_directory(directories: &[Directory], policy: AppleSync) -> Result<()> {
    for dir in directories {
        sync_file(&dir.file, policy).map_err(|error| Error::io(&dir.path, error))?;
    }
    Ok(())
}

fn staging_capacity() -> Option<usize> {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    {
        let mut limits = std::mem::MaybeUninit::<libc::rlimit>::uninit();
        // SAFETY: successful getrlimit writes the two limits to the allocated structure.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, limits.as_mut_ptr()) } != 0 { return None; }
        let soft = (unsafe { limits.assume_init() }).rlim_cur;
        let capacity = (soft.saturating_sub(64) / 6).min(MAX_STAGED_FILES as libc::rlim_t) as usize;
        return (capacity >= 8).then_some(capacity);
    }
    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    None
}
