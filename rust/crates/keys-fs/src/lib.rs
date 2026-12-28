//! Filesystem key media, for a single node and development only.
//!
//! Both key "buckets" are directories on local disk, and the domain key is a
//! 32-byte local file created with mode 0600. Its bytes are never logged and
//! never appear in an error. These media guarantee neither durable custody nor
//! irreversible destruction: one host's disk does not survive the
//! loss of that host, two directories on it are not an independent replica,
//! and a filesystem gives no assurance that an unlinked file leaves no
//! readable copy. Never use it in production. Only `Deployment::Local` of
//! `rtdb-deploy` opens it, whose processes listen on loopback alone.
//!
//! Every write goes to a temp file that is fsynced, bound under its name, and
//! then the directory is fsynced: the states of `logkeeper_durable`. A create binds with a hard link, so it stays
//! create-only; a replace binds with a rename. A destroy is a replace with the
//! tombstone in both directories, which unlinks the generation's file and every temp file that a stopped create of it
//! left there.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic))]

use std::{
    fs,
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;
use rtdb_seal::{KeyMaterial, NonceMode, Record, Sealed};
use rtdb_keys::bucket::{DomainMaterial, bind};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod file_step;

use rtdb_keys::{BucketKeyService, BucketPosture, KeyBucket, KeyPosture, Keystore, Medium, WrapContext};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::{DataKey, KeyFailure, data_key, random_key};
use bijection_effects::{Entropy, Monotonic, run_offloaded};
use logkeeper_durable::{Disk, SyncPolicy, Synced, sync_directory};

const FILE_KMS: &str = "rtdb/file-kms/v1";
const PRIMARY_REGION: &str = "local-primary";
const REPLICA_REGION: &str = "local-replica";
const KEY_FILE: &str = "domain.key";

/// Single node and development only. Generations live under
/// `root/primary` and `root/replica`, and the wrapping key in
/// `root/domain.key`, created with mode 0600 if absent. Every write is
/// fsynced and bound atomically, so keys last as long as this one disk.
/// `qualification()` reports no replica in step.
pub async fn files(domain: StorageDomain, root: impl Into<PathBuf>, policy: SyncPolicy, effects: &rtdb_effects::Effects) -> Result<BucketKeyService> {
    let root = root.into();
    let runtime = effects.monotonic().clone();
    let entropy = effects.entropy().clone();
    let (primary, replica) = offload(effects.monotonic().as_ref(), move || -> Result<(Medium, Medium)> {
        fs::create_dir_all(&root).map_err(|error| io_failure("create the key directory", &error))?;
        let key = root.join(KEY_FILE);
        let medium = |directory: &str, region: &str| -> Result<Medium> {
            Ok(Medium {
                bucket: Arc::new(FileBucket::open(root.join(directory), region, runtime.clone(), entropy.clone(), policy)?),
                keystore: Arc::new(FileKeystore::open(&key, region, entropy.clone(), policy)?),
            })
        };
        Ok((medium("primary", PRIMARY_REGION)?, medium("replica", REPLICA_REGION)?))
    })
    .await??;
    BucketKeyService::open_local(domain, primary, replica, effects).await
}

/// A key bucket on a local directory.
pub struct FileBucket {
    policy: SyncPolicy,
    runtime: Arc<dyn Monotonic>,
    entropy: Arc<dyn Entropy>,
    root: PathBuf,
    region: String,
}

impl FileBucket {
    /// Creates `root` if it does not exist.
    pub fn open(
        root: impl Into<PathBuf>, region: impl Into<String>, runtime: Arc<dyn Monotonic>, entropy: Arc<dyn Entropy>, policy: SyncPolicy,
    ) -> Result<Self> {
        let root = root.into();
        ensure_directory(&root, &root, policy).map_err(|error| io_failure("create the key directory", &error))?;
        Ok(Self {
            root,
            policy,
            runtime,
            entropy,
            region: region.into(),
        })
    }

    fn path(&self, name: &str) -> Result<PathBuf> {
        let relative = Path::new(name);
        let strays = relative.components().filter(|component| !matches!(component, Component::Normal(_))).count();
        if !file_step::is_plain_name(name.is_empty(), strays) {
            return Err(Anomaly::from_code(
                rtdb_keys::errors::KEY_OBJECT_NAME,
                "A key object name is a relative path of plain components",
            ));
        }
        Ok(self.root.join(relative))
    }
}

#[async_trait]
impl KeyBucket for FileBucket {
    async fn posture(&self) -> Result<BucketPosture> {
        Ok(BucketPosture {
            region: self.region.clone(),
            versioning_never_enabled: true,
            replication: false,
            object_lock: false,
            object_store: None,
        })
    }

    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        let path = self.path(name)?;
        blocking(self.runtime.as_ref(), "read a key object", move || {
            let read = fs::read(&path);
            if file_step::is_missing(absence(&read)) { Ok(None) } else { read.map(Some) }
        })
        .await
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        let policy = self.policy;
        let (root, path, bytes, entropy) = (self.root.clone(), self.path(name)?, bytes.to_vec(), Arc::clone(&self.entropy));
        blocking(self.runtime.as_ref(), "create a key object", move || create_file(&root, &path, &bytes, entropy.as_ref(), policy)).await
    }

    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let policy = self.policy;
        let (root, path, bytes, entropy) = (self.root.clone(), self.path(name)?, bytes.to_vec(), Arc::clone(&self.entropy));
        blocking(self.runtime.as_ref(), "replace a key object", move || replace_file(&root, &path, &bytes, entropy.as_ref(), policy)).await
    }
}

/// A keystore whose domain key is a local 32-byte file. Every region label opened on the
/// same file shares its material, as a multi-Region KMS key does.
pub struct FileKeystore {
    entropy: Arc<dyn Entropy>,
    key_id: String,
    region: String,
    material: KeyMaterial<DomainMaterial>,
}

impl FileKeystore {
    /// Reads the key file, or creates it with mode 0600 if absent. Refuses a
    /// file of the wrong size or, on Unix, one readable by group or others.
    pub fn open(path: &Path, region: impl Into<String>, entropy: Arc<dyn Entropy>, policy: SyncPolicy) -> Result<Self> {
        let held = read_key(path);
        let material = if file_step::is_missing(absence(&held)) {
            create_key(path, entropy.as_ref(), policy)?
        } else {
            held.map_err(|error| io_failure("read the domain key", &error))?
        };
        Ok(Self {
            entropy,
            key_id: format!("file:{}", path.display()),
            region: region.into(),
            material: KeyMaterial::from_secret(material),
        })
    }
}

#[async_trait]
impl Keystore for FileKeystore {
    async fn posture(&self) -> Result<KeyPosture> {
        Ok(KeyPosture {
            key_id: self.key_id.clone(),
            region: self.region.clone(),
            multi_region: true,
            enabled: true,
            symmetric: true,
        })
    }

    async fn wrap(&self, key: &DataKey, context: &WrapContext) -> Result<Vec<u8>> {
        Ok(Record::seal(&self.material, &bind(FILE_KMS, context), NonceMode::Random(self.entropy.as_ref()), key.as_slice())?
            .into_bytes().to_vec())
    }

    async fn unwrap(&self, wrapped: &[u8], context: &WrapContext) -> std::result::Result<DataKey, KeyFailure> {
        let opened = Record::open(&self.material, &bind(FILE_KMS, context), &Sealed::from_bytes(wrapped.to_vec()))
            .map_err(KeyFailure::Unavailable)?;
        data_key(opened.as_slice())
    }
}

/// None where a file call succeeded, and else whether it failed because nothing has the name.
fn absence<T>(done: &io::Result<T>) -> Option<bool> {
    done.as_ref().err().map(|error| error.kind() == io::ErrorKind::NotFound)
}

/// A new key at `path`, or the one that another opener created there first.
fn create_key(path: &Path, entropy: &dyn Entropy, policy: SyncPolicy) -> Result<DataKey> {
    let created = random_key(entropy)?;
    let bound = parent(path).and_then(|directory| create_file(directory, path, &*created, entropy, policy))
        .map_err(|error| io_failure("create the domain key", &error))?;
    if file_step::adopts_other(bound) {
        read_key(path).map_err(|error| io_failure("read the domain key", &error))
    } else {
        Ok(created)
    }
}

fn read_key(path: &Path) -> io::Result<DataKey> {
    let mut file = fs::File::open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if file_step::others_may_use(file.metadata()?.permissions().mode()) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the domain key file is readable by group or others",
            ));
        }
    }
    let mut bytes = Zeroizing::new(Vec::with_capacity(33));
    Read::take(&mut file, file_step::read_bound()).read_to_end(&mut bytes)?;
    if !file_step::is_whole_key(bytes.len()) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "the domain key file is not 32 bytes"));
    }
    let mut material = DataKey::new([0; 32]);
    material.copy_from_slice(&bytes);
    Ok(material)
}

/// Binds `bytes` at `path` only if nothing is bound there. `false` if taken.
fn create_file(root: &Path, path: &Path, bytes: &[u8], entropy: &dyn Entropy, policy: SyncPolicy) -> io::Result<bool> {
    let directory = parent(path)?;
    ensure_directory(root, directory, policy)?;
    let (temp, staged) = write_temp(directory, path, bytes, entropy, policy)?;
    let published = staged.publish_new();
    let removed = fs::remove_file(&temp);
    let bound = published?;
    removed?;
    match bound {
        Some(published) => published.settle().map(|_| true),
        // The creator that came first may have stopped before its own sync.
        None => sync_directory(directory, policy).map(|()| false),
    }
}

/// Replaces whatever is bound at `path`; the previous file is unlinked. A create that stopped before it removed its temp
/// file left the old bytes under a second name, so that name goes first. A writer that still uses it fails.
fn replace_file(root: &Path, path: &Path, bytes: &[u8], entropy: &dyn Entropy, policy: SyncPolicy) -> io::Result<()> {
    let directory = parent(path)?;
    ensure_directory(root, directory, policy)?;
    remove_left_overs(directory, &temp_prefix(path)?)?;
    let (temp, staged) = write_temp(directory, path, bytes, entropy, policy)?;
    let published = staged.publish().inspect_err(|_| {
        let _ = fs::remove_file(&temp);
    })?;
    published.settle().map(drop)
}

/// Removes the files of `directory` whose names begin with `left`.
fn remove_left_overs(directory: &Path, left: &str) -> io::Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if file_step::is_left_over(entry.file_name().to_string_lossy().as_bytes(), left.as_bytes()) {
            let removed = fs::remove_file(entry.path());
            if !file_step::is_removed(absence(&removed)) { return removed; }
        }
    }
    Ok(())
}

/// How the names of the temp files for `path` begin.
fn temp_prefix(path: &Path) -> io::Result<String> {
    let name = path.file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "a key file needs a name"))?;
    Ok(format!(".tmp-{}-", name.to_string_lossy()))
}

/// A synced file of `bytes` for the name `path`, and the temporary name that its caller removes.
fn write_temp(directory: &Path, path: &Path, bytes: &[u8], entropy: &dyn Entropy, policy: SyncPolicy) -> io::Result<(PathBuf, Synced<Disk>)> {
    let unique = uuid::Uuid::from_bytes(rtdb_effects::entropy::uuid_from(entropy).map_err(|error| io::Error::other(error.to_string()))?);
    let temp = directory.join(format!("{}{unique}", temp_prefix(path)?));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut written = Disk(policy).create(&options, &temp, path)?;
    let filled = written.file().write_all(bytes);
    match filled.and_then(|()| written.sync()) {
        Ok(synced) => Ok((temp, synced)),
        Err(error) => {
            let _ = fs::remove_file(&temp);
            Err(error)
        }
    }
}

/// Creates `directory` and fsyncs the parent of each entry up to `root`. A directory that stands already may come from a
/// creator that has not synced it, so it is synced too.
fn ensure_directory(root: &Path, directory: &Path, policy: SyncPolicy) -> io::Result<()> {
    fs::create_dir_all(directory)?;
    for ancestor in directory.ancestors().skip(1) {
        let named = if ancestor.as_os_str().is_empty() { Path::new(".") } else { ancestor };
        sync_directory(named, policy)?;
        if file_step::ends_walk(ancestor == root, ancestor.starts_with(root)) {
            break;
        }
    }
    Ok(())
}

fn parent(path: &Path) -> io::Result<&Path> {
    path.parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "a key file needs a directory"))
}

async fn offload<T: Send + 'static>(
    runtime: &dyn Monotonic,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    run_offloaded(runtime, move || std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)))
        .await.map_err(|_| task_failure())
}

async fn blocking<T: Send + 'static>(
    runtime: &dyn Monotonic,
    action: &'static str,
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T> {
    offload(runtime, operation).await?
        .map_err(|error| io_failure(action, &error))
}

fn io_failure(action: &str, error: &io::Error) -> Anomaly {
    Anomaly::from_code(
        rtdb_keys::errors::KEY_FILE,
        format!("Could not {action}: {error}"),
    )
}

fn task_failure() -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_FILE_TASK, "A key file task did not complete")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, ProcessIdentity, Seed};
    use rtdb_keys::{FaultyKeyService, KeyService, contract::exercise};
    use rtdb_storage_encoding::coord::{DatabaseId, SpaceId};

    #[tokio::test]
    async fn file_backed_bucket_key_service_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let domain = StorageDomain::new("key-service-contract").unwrap();
        let service = files(domain, directory.path(), Default::default(), &rtdb_effects::system::effects())
            .await
            .unwrap();
        assert!(!service.qualification().replica_in_step);
        exercise(&service, SpaceId::catalog(DatabaseId([1; 16]))).await;
        directory.close().unwrap();
    }

    #[test]
    fn faulty_file_backed_bucket_key_service_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let det = DeterministicEffects::new(Seed(30), FaultPlan::empty()).unwrap();
        det.block_on(async {
            let domain = StorageDomain::new("key-service-contract").unwrap();
            let service = files(domain, directory.path(), Default::default(), &rtdb_effects::system::effects())
                .await
                .unwrap();
            let faulty = FaultyKeyService::new(
                Arc::new(service),
                det.consultation(),
                ProcessIdentity::new("n1"),
            );
            exercise(&faulty, SpaceId::catalog(DatabaseId([1; 16]))).await;
        });
        assert!(!det.trace().is_empty());
        directory.close().unwrap();
    }

    #[tokio::test]
    async fn a_replace_removes_the_copy_that_a_stopped_create_left() {
        let directory = tempfile::tempdir().unwrap();
        let bucket = FileBucket::open(directory.path(), PRIMARY_REGION, rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), SyncPolicy::Full).unwrap();
        for name in ["keys/d/1", "keys/d/2"] {
            assert!(bucket.create(name, b"live").await.unwrap());
        }
        let held = directory.path().join("keys/d");
        for (name, left) in [("1", ".tmp-1-stopped"), ("2", ".tmp-2-stopped")] {
            fs::hard_link(held.join(name), held.join(left)).unwrap();
        }

        bucket.replace("keys/d/1", b"destroyed").await.unwrap();

        let mut names: Vec<_> = fs::read_dir(&held).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        assert_eq!(names, [".tmp-2-stopped", "1", "2"], "only the copies of the replaced object go");
        assert_eq!(bucket.get("keys/d/1").await.unwrap().as_deref(), Some(b"destroyed".as_slice()));
    }
}
