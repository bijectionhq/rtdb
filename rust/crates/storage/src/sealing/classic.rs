//! File-backed key custody for an explicitly enrolled Classic object root.

use crate::ObjectRead;
use std::{
    fs::{self, File},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use ring::{
    digest::{SHA256, digest},
    rand::{SecureRandom, SystemRandom},
};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use super::{EncryptingStore, ObjectCipher, UnitOperation, UnitOutput, cipher::Cipher};
use crate::{AppleSync, Error, IoRegion, ObjectKey, ObjectStore, sync_directory};

mod local_erasure;
pub use local_erasure::{LocalErasureCustody, LocalErasureEnrollment, open_local_enrollment};

const OWNER: &str = "~rtdb-classic-key-lineage";
const KEY_BYTES: usize = 32;

#[derive(Clone)]
pub struct ClassicKeyVault {
    path: Arc<Path>,
    apple_sync: AppleSync,
}

impl ClassicKeyVault {
    /// The vault path belongs to the original key owner and is excluded from payload backups.
    pub fn open(path: &Path) -> Result<Self> {
        let path = path.canonicalize().map_err(io(path))?;
        let metadata = fs::metadata(&path).map_err(io(&path))?;
        if !metadata.is_dir() {
            return Err(invalid("The Classic key vault is not a directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(invalid("The Classic key vault directory must be private"));
            }
        }
        Ok(Self { path: path.into(), apple_sync: AppleSync::Full })
    }

    /// Selects the Apple platform sync policy for this vault's durable writes.
    pub fn with_apple_sync(mut self, apple_sync: AppleSync) -> Self {
        self.apple_sync = apple_sync;
        self
    }

    pub fn apple_sync(&self) -> AppleSync { self.apple_sync }

    pub fn require_separate_path(&self, payload: &Path) -> Result<()> {
        let payload = payload.canonicalize().map_err(io(payload))?;
        if payload.starts_with(self.path.as_ref()) || self.path.starts_with(payload) {
            return Err(invalid(
                "The Classic key vault must be outside the payload tree",
            ));
        }
        Ok(())
    }

    pub async fn require_unenrolled(store: &dyn ObjectStore) -> Result<()> {
        let marker = ObjectKey::new(OWNER)?;
        match store.head_fresh(&marker).await {
            Err(Error::MissingObject(_)) => Ok(()),
            Ok(_) => Err(invalid("The Classic root requires its original key vault")),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn units(
        &self,
        store: &dyn ObjectStore,
        region: Arc<IoRegion>,
        allow_enrollment: bool,
    ) -> Result<Arc<ClassicObjectKeys>> {
        self.object_units(store, region, allow_enrollment, None).await
    }

    pub async fn local_units(
        &self,
        store: &crate::LocalStore,
        region: Arc<IoRegion>,
        allow_enrollment: bool,
        erasure: Option<LocalErasureEnrollment>,
    ) -> Result<Arc<ClassicObjectKeys>> {
        self.object_units(store, region, allow_enrollment, erasure).await
    }

    async fn object_units(
        &self,
        store: &dyn ObjectStore,
        region: Arc<IoRegion>,
        allow_enrollment: bool,
        erasure: Option<LocalErasureEnrollment>,
    ) -> Result<Arc<ClassicObjectKeys>> {
        let marker = ObjectKey::new(OWNER)?;
        let read = || async {
            let size = store.head_fresh(&marker).await?.size;
            if !matches!(size, 16 | 17) {
                return Err(Error::Task("The Classic key lineage is malformed".into()));
            }
            store.read_object(&marker, ObjectRead::FreshExact(size as usize)).await
        };
        let anchor = match read().await {
            Ok(bytes) => bytes,
            Err(Error::MissingObject(_)) if allow_enrollment => {
                let objects = store.list(None).await?;
                if objects.iter().any(|object| object.key != marker) {
                    return Err(invalid(
                        "Existing Classic data has no immutable key lineage",
                    ));
                }
                let vault = self.clone();
                let proposed = erasure.clone();
                let proposal = region.run_blocking(move || {
                    let id = Uuid::new_v4();
                    let scope = vault.path.join(id.simple().to_string());
                    fs::create_dir(&scope).map_err(io(&scope))?;
                    let version = match proposed {
                        Some(enrollment) if enrollment.enroll_if_pristine(&scope, vault.apple_sync)? => Some(enrollment.version()),
                        _ => None,
                    };
                    sync_directory(&vault.path, vault.apple_sync).map_err(io(&vault.path))?;
                    let mut bytes = id.as_bytes().to_vec();
                    bytes.extend(version);
                    Ok(bytes)
                }).await?;
                let publication = store.put(&marker, Bytes::from(proposal)).await;
                match read().await {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        publication?;
                        return Err(error.into());
                    }
                }
            }
            Err(error) => return Err(error.into()),
        };
        let id = Uuid::from_slice(&anchor[..16])
            .map_err(|_| invalid("The Classic key lineage is malformed"))?;
        let path = self.path.join(id.simple().to_string());
        if !path.is_dir() {
            return Err(invalid("The original Classic key authority is unavailable"));
        }
        let apple_sync = self.apple_sync;
        let erasure = match anchor.get(16) {
            None => None,
            Some(&version) if matches!(version, local_erasure::LINEAGE_VERSION | local_erasure::KAFKA_LINEAGE_VERSION) => {
                let enrollment = erasure.ok_or_else(|| invalid("The enrolled Local root requires its original erasure custody"))?;
                if enrollment.version() != version { return Err(invalid("The Local root has another erasure log provider")); }
                let path = path.clone();
                Some(Arc::new(region.run_blocking(move || enrollment.reopen(path, id, apple_sync)).await?))
            }
            _ => return Err(invalid("The Classic key lineage version is unsupported")),
        };
        Ok(Arc::new(ClassicObjectKeys { path: path.into(), region, erasure, apple_sync }))
    }

    pub fn wrap(
        store: Arc<dyn ObjectStore>,
        keys: Arc<ClassicObjectKeys>,
    ) -> Result<EncryptingStore> {
        let erasure = keys.erasure.clone();
        Ok(EncryptingStore::with_units(store, keys).with_classic_control(ObjectKey::new(OWNER)?)
            .with_local_erasure_custody(erasure))
    }
}

fn kafka_erasure_scope(vault: &Path, topic: Uuid) -> PathBuf {
    vault.join(format!("kafka-erasure-{}", topic.simple()))
}

fn kafka_owner_bytes((owner, replica): (Uuid, bool)) -> [u8; 17] {
    let mut bytes = [0; 17];
    bytes[..16].copy_from_slice(owner.as_bytes());
    bytes[16] = u8::from(replica);
    bytes
}

fn require_kafka_erasure_owner(vault: &Path, topic: Uuid, owner: Option<(Uuid, bool)>) -> crate::Result<()> {
    let path = kafka_erasure_scope(vault, topic).join("owner");
    let found: Option<[u8; 17]> = match fs::read(&path) {
        Ok(bytes) => Some(bytes.try_into().map_err(|_| kafka_owner_mismatch())?),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(io(&path)(error)),
    };
    if found != owner.map(kafka_owner_bytes) {
        return Err(kafka_owner_mismatch());
    }
    Ok(())
}

fn kafka_owner_mismatch() -> Error {
    Error::Closed("The Kafka topic requires its original Default erasure enrollment".into())
}

pub struct ClassicObjectKeys {
    path: Arc<Path>,
    region: Arc<IoRegion>,
    erasure: Option<Arc<LocalErasureCustody>>,
    apple_sync: AppleSync,
}

impl ClassicObjectKeys {
    pub fn has_erasure_custody(&self) -> bool { self.erasure.is_some() }

    fn name(&self, key: &ObjectKey) -> PathBuf {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
        let digest = digest(&SHA256, key.as_str().as_bytes());
        self.path.join(URL_SAFE_NO_PAD.encode(digest.as_ref()))
    }

    /// Settles the slot at the original vault after the enrollment has excluded all uses.
    pub async fn withdraw(&self, key: &ObjectKey) -> crate::Result<()> {
        self.withdraw_units(std::slice::from_ref(key)).await
    }

    pub(crate) async fn withdraw_units(&self, keys: &[ObjectKey]) -> crate::Result<()> {
        if keys.is_empty() { return Ok(()); }
        let paths = keys.iter().map(|key| {
            if key.as_str() == OWNER { return Err(Error::InvalidKey(key.to_string())); }
            Ok(self.name(key))
        }).collect::<crate::Result<Vec<_>>>()?;
        let apple_sync = self.apple_sync;
        self.region.run_blocking(move || {
            for path in paths { withdraw_slot(&path, apple_sync)?; }
            Ok(())
        }).await?;
        Ok(())
    }
}

fn withdraw_slot(path: &Path, apple_sync: AppleSync) -> crate::Result<()> {
    let _lock = lock(path)?;
    let fence = path.with_extension("closed");
    match File::options().write(true).create_new(true).open(&fence) {
        Ok(file) => crate::sync_file(&file, apple_sync).map_err(io(&fence))?,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(io(&fence)(error)),
    }
    let parent = path.parent().expect("the slot has its vault directory");
    sync_directory(parent, apple_sync).map_err(io(parent))?;
    for file in [path, path.with_extension("pending").as_path()] {
        match fs::remove_file(file) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(io(file)(error)),
        }
    }
    sync_directory(parent, apple_sync).map_err(io(parent))
}

#[async_trait::async_trait]
impl ObjectCipher for ClassicObjectKeys {
    async fn withdraw(&self, key: &ObjectKey) -> crate::Result<()> {
        ClassicObjectKeys::withdraw(self, key).await
    }

    async fn withdraw_all(&self, keys: &[ObjectKey]) -> crate::Result<()> {
        self.withdraw_units(keys).await
    }

    async fn operate(
        &self,
        key: &ObjectKey,
        operation: UnitOperation,
    ) -> crate::Result<UnitOutput> {
        if key.as_str() == OWNER {
            return Err(Error::InvalidKey(key.to_string()));
        }
        let path = self.name(key);
        let apple_sync = self.apple_sync;
        self.region
            .read(Arc::clone(&self.path), key.clone(), move |_, key| {
                if matches!(operation, UnitOperation::Grant) {
                    let custody = Arc::new(open_slot_lock(&path)?);
                    custody.lock_shared().map_err(io(&path))?;
                    if path.with_extension("closed").try_exists().map_err(io(&path))? {
                        return Err(Error::ErasedUnderView);
                    }
                    if fs::metadata(&path).map_err(io(&path))?.len() != KEY_BYTES as u64 {
                        return Err(Error::Task("Invalid Classic unit key".into()));
                    }
                    return Ok(UnitOutput::HeldGrant { until: None, custody });
                }
                with_key(&path, operation.provisions(), apple_sync, |cipher| {
                    operation.apply(cipher, key)
                })
            })
            .await
    }
}

fn with_key<T>(
    path: &Path,
    provision: bool,
    apple_sync: AppleSync,
    operate: impl FnOnce(&Cipher) -> crate::Result<T>,
) -> crate::Result<T> {
    let _lock = lock(path)?;
    if path
        .with_extension("closed")
        .try_exists()
        .map_err(io(path))?
    {
        return Err(Error::ErasedUnderView);
    }
    let mut material: [u8; KEY_BYTES] = match fs::read(path) {
        Ok(bytes) => bytes
            .try_into()
            .map_err(|_| Error::Task("Invalid Classic unit key".into()))?,
        Err(error) if error.kind() == ErrorKind::NotFound && provision => create(path, apple_sync)?,
        Err(error) => return Err(io(path)(error)),
    };
    let cipher = Cipher::new(&material).map_err(|error| Error::Task(error.to_string()));
    material.fill(0);
    operate(&cipher?)
}

fn open_slot_lock(path: &Path) -> crate::Result<File> {
    let lock = path.with_extension("lock");
    File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock)
        .map_err(io(&lock))
}

fn lock(path: &Path) -> crate::Result<File> {
    let file = open_slot_lock(path)?;
    file.lock().map_err(io(&path.with_extension("lock")))?;
    Ok(file)
}

fn create(path: &Path, apple_sync: AppleSync) -> crate::Result<[u8; KEY_BYTES]> {
    let mut material = [0; KEY_BYTES];
    SystemRandom::new()
        .fill(&mut material)
        .map_err(|_| Error::Task("No randomness for the Classic unit key".into()))?;
    let temporary = path.with_extension("pending");
    match fs::remove_file(&temporary) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(io(&temporary)(error)),
    }
    let mut options = File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary).map_err(io(&temporary))?;
    file.write_all(&material).map_err(io(&temporary))?;
    crate::sync_file(&file, apple_sync).map_err(io(&temporary))?;
    drop(file);
    fs::rename(&temporary, path).map_err(io(path))?;
    let parent = path.parent().expect("the slot has its vault directory");
    sync_directory(parent, apple_sync).map_err(io(parent))?;
    Ok(material)
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.storage/classic-key-vault", message)
}

fn io(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    |source| Error::Io {
        path: path.to_owned(),
        source: source.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;

    #[tokio::test]
    async fn an_enrolled_root_requires_its_original_vault_and_a_withdrawn_slot_stays_closed()
    -> Result<()> {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for path in [root.path(), other.path()] {
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        let vault = ClassicKeyVault::open(root.path())?;
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let io = IoRegion::new();
        let units = vault.units(store.as_ref(), Arc::clone(&io), true).await?;
        let sealed = ClassicKeyVault::wrap(Arc::clone(&store), Arc::clone(&units))?;
        let key = ObjectKey::new("blocks/root")?;
        let body = Bytes::from_static(b"root");
        sealed.put(&key, body.clone()).await?;
        assert_ne!(store.read_object(&key, ObjectRead::Whole).await?, body);
        assert_eq!(sealed.read_object(&key, ObjectRead::Whole).await?, body);
        assert!(
            ClassicKeyVault::open(other.path())?
                .units(store.as_ref(), Arc::clone(&io), true)
                .await
                .is_err()
        );
        units.withdraw(&key).await?;
        assert!(matches!(
            sealed.read_object(&key, ObjectRead::Whole).await,
            Err(Error::ErasedUnderView)
        ));
        assert!(matches!(
            sealed.put(&key, body).await,
            Err(Error::ErasedUnderView)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn classic_vaults_carry_independent_apple_sync_policies() -> Result<()> {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for path in [first.path(), second.path()] {
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
            }
        }
        let full = ClassicKeyVault::open(first.path())?;
        let fsync = ClassicKeyVault::open(second.path())?.with_apple_sync(AppleSync::Fsync);
        assert_eq!(full.apple_sync(), AppleSync::Full);
        assert_eq!(fsync.apple_sync(), AppleSync::Fsync);
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let units = fsync.units(store.as_ref(), IoRegion::new(), true).await?;
        assert_eq!(units.apple_sync, AppleSync::Fsync);
        Ok(())
    }
}
