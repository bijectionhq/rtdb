//! Key slots for immutable units in installed storage.

use std::{
    fs::{self, File},
    io::ErrorKind,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use ring::digest::{Context, SHA256, digest};
use rtdb_storage::{Error, IoRegion, ObjectKey, sealing::ObjectCipher};
use rtdb_types::{Anomaly, Result};

use crate::cipher::Cipher;

use super::{KEY_BYTES, KeyService, LocalKeyService, UnitOperation, UnitOutput, journal::key_error};

pub(super) const SLOT_PREFIX: &str = "unit-";
const NAMESPACE_CLOSED: &[u8] = b"RTDB-unit-namespace-closed-v1";
pub(super) const OPERATION_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
pub struct UnitScope([u8; 32], UnitRouting);

#[derive(Clone, Copy)]
enum UnitRouting { Exact, Publication }

impl UnitScope {
    pub(crate) fn new(
        placement: ordered_logkeeper::ordered::Placement,
        purpose: &'static [u8],
        residence: &[u8],
    ) -> Self {
        let mut digest = Context::new(&SHA256);
        digest.update(b"rtdb.multi/unit-scope/v2\0");
        digest.update(placement.deployment.as_bytes());
        digest.update(placement.incarnation.as_bytes());
        digest.update(placement.group.as_bytes());
        digest.update(&placement.generation.to_be_bytes());
        digest.update(purpose);
        digest.update(b"\0");
        digest.update(residence);
        Self(digest.finish().as_ref().try_into().expect("SHA-256 width"), UnitRouting::Exact)
    }

    pub(super) fn namespace(self) -> String {
        format!("{SLOT_PREFIX}{}", hex(&self.0))
    }

    pub(super) fn archive(id: &str) -> Self {
        let mut digest = Context::new(&SHA256);
        digest.update(b"rtdb.multi/archive-unit-scope/v1\0");
        digest.update(id.as_bytes());
        Self(digest.finish().as_ref().try_into().expect("SHA-256 width"), UnitRouting::Exact)
    }

    pub(crate) fn replay_objects(provider: [u8; 32], residence: &str, log_epoch: i32) -> Self {
        let mut digest = Context::new(&SHA256);
        digest.update(b"rtdb.multi/replay-object-scope/v1\0");
        digest.update(&provider);
        digest.update(&log_epoch.to_be_bytes());
        digest.update(residence.as_bytes());
        Self(digest.finish().as_ref().try_into().expect("SHA-256 width"), UnitRouting::Exact)
    }

    pub(crate) fn ordered_index(residence: &str, index: &str, generation: u64) -> Self {
        let mut digest = Context::new(&SHA256);
        digest.update(b"rtdb.multi/ordered-index-key-scope/v1\0");
        digest.update(residence.as_bytes());
        digest.update(b"\0");
        digest.update(index.as_bytes());
        digest.update(b"\0");
        digest.update(&generation.to_be_bytes());
        Self(digest.finish().as_ref().try_into().expect("SHA-256 width"), UnitRouting::Exact)
    }

    pub(crate) fn directory_serving(org: &str, lineage: &str) -> Self {
        let mut digest = Context::new(&SHA256);
        digest.update(b"rtdb.multi/directory-serving-scope/v1\0");
        digest.update(org.as_bytes());
        digest.update(b"\0");
        digest.update(lineage.as_bytes());
        Self(digest.finish().as_ref().try_into().expect("SHA-256 width"), UnitRouting::Publication)
    }

    pub(crate) fn publication_origin(prefix: &str) -> [u8; 32] {
        let mut origin = Context::new(&SHA256);
        origin.update(b"rtdb.multi/serving-publication-residence/v1\0");
        origin.update(prefix.as_bytes());
        origin.finish().as_ref().try_into().expect("SHA-256 width")
    }

    pub(crate) fn publication_scope(self, origin: [u8; 32]) -> Self {
        let mut scope = Context::new(&SHA256);
        scope.update(b"rtdb.multi/directory-publication-scope/v1\0");
        scope.update(&self.0);
        scope.update(&origin);
        Self(scope.finish().as_ref().try_into().expect("SHA-256 width"), UnitRouting::Exact)
    }

    fn selected_slot(self, name: &ObjectKey) -> rtdb_storage::Result<UnitSlot> {
        use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

        if matches!(self.1, UnitRouting::Exact) { return Ok(self.slot(name)); }
        let (origin, logical) = name.as_str().strip_prefix("publications/")
            .and_then(|relative| relative.split_once('/'))
            .ok_or_else(|| Error::InvalidKey(name.to_string()))?;
        let tag: [u8; 32] = URL_SAFE_NO_PAD.decode(origin).ok().and_then(|tag| tag.try_into().ok())
            .filter(|tag| *tag != [0; 32]).ok_or_else(|| Error::InvalidKey(name.to_string()))?;
        let (attempt, logical) = logical.split_once('/').ok_or_else(|| Error::InvalidKey(name.to_string()))?;
        let attempt = uuid::Uuid::parse_str(attempt).ok().filter(|id| !id.is_nil())
            .ok_or_else(|| Error::InvalidKey(name.to_string()))?;
        Ok(self.publication_slot(rtdb_types::ServingPublication { origin: tag, attempt }, &ObjectKey::new(logical)?))
    }

    pub(crate) fn directory_publication_slot(
        org: &str, lineage: &str, publication: rtdb_types::ServingPublication, object: &ObjectKey,
    ) -> UnitSlot {
        Self::directory_serving(org, lineage).publication_slot(publication, object)
    }

    fn publication_slot(self, publication: rtdb_types::ServingPublication, object: &ObjectKey) -> UnitSlot {
        let mut name = Context::new(&SHA256);
        name.update(b"rtdb.multi/directory-publication-attempt/v1\0");
        name.update(publication.attempt.as_bytes());
        name.update(object.as_str().as_bytes());
        UnitSlot {
            scope: self.publication_scope(publication.origin),
            digest: name.finish().as_ref().try_into().expect("SHA-256 width"),
        }
    }

    pub(super) fn slot(self, object: &ObjectKey) -> UnitSlot {
        let name = digest(&SHA256, object.as_str().as_bytes());
        UnitSlot {
            scope: self,
            digest: name.as_ref().try_into().expect("SHA-256 width"),
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").expect("write to String");
    }
    out
}

pub struct UnitSlot {
    pub(super) scope: UnitScope,
    pub(super) digest: [u8; 32],
}

impl UnitSlot {
    pub(super) fn id(&self) -> String {
        format!("{}-{}", self.scope.namespace(), hex(&self.digest))
    }
}

/// The immutable object namespace selects the slot. The key service retains
/// material and tombstones separately from object storage and its backups.
#[derive(Clone)]
pub(crate) struct UnitLedger {
    keys: Arc<dyn KeyService>,
    scope: UnitScope,
    io: Arc<IoRegion>,
    deadline: Option<Instant>,
}

impl UnitLedger {
    pub(crate) fn new(keys: Arc<dyn KeyService>, scope: UnitScope, io: Arc<IoRegion>) -> Self {
        Self {
            keys,
            scope,
            io,
            deadline: None,
        }
    }

    pub(crate) fn bounded(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub(crate) async fn operate(
        &self,
        name: &ObjectKey,
        operation: UnitOperation,
    ) -> rtdb_storage::Result<UnitOutput> {
        let work = self
            .keys
            .use_unit_key(self.scope.selected_slot(name)?, name.clone(), operation, &self.io);
        let Some(deadline) = self.deadline else {
            return work.await;
        };
        let now = Instant::now();
        if now >= deadline {
            return Err(expired());
        }
        let lease = Arc::new(rtdb_storage::ReadLease::until(deadline));
        let result = tokio::time::timeout_at(deadline.into(), IoRegion::leased(Some(lease), work))
            .await
            .map_err(|_| expired())?;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        result
    }

    pub(crate) async fn withdraw_scope(&self) -> Result<()> {
        self.keys.withdraw_unit_scope(self.scope, &self.io).await
    }

    pub(crate) async fn withdraw(&self, name: &ObjectKey) -> Result<()> {
        self.keys
            .withdraw_unit_key(self.scope.selected_slot(name)?, &self.io)
            .await
    }
}

#[async_trait::async_trait]
impl ObjectCipher for UnitLedger {
    fn delivery_deadline(&self) -> Option<Instant> { self.deadline }

    async fn operate(&self, name: &ObjectKey, operation: UnitOperation) -> rtdb_storage::Result<UnitOutput> {
        UnitLedger::operate(self, name, operation).await
    }
}

pub(super) fn unsupported() -> Anomaly {
    Anomaly::unsupported(
        "rtdb.multi/unit-key-authority",
        "The key provider has no immutable-unit custody ledger",
    )
}

pub(super) fn expired() -> Error {
    Error::Closed("The unit cryptography operation expired".into())
}

pub(super) fn with_material<T>(
    mut material: [u8; KEY_BYTES],
    deadline: Instant,
    operation: impl FnOnce(&Cipher) -> rtdb_storage::Result<T>,
) -> rtdb_storage::Result<T> {
    let result = operation(&cipher_from_material(&mut material, deadline)?);
    if Instant::now() >= deadline {
        return Err(expired());
    }
    result
}

#[cfg(any(feature = "dynamodb", feature = "s3-key-vault"))]
pub(super) fn apply_with_material<'a>(
    material: &mut [u8; KEY_BYTES],
    deadline: Instant,
    name: &'a ObjectKey,
    operation: UnitOperation,
) -> impl std::future::Future<Output = rtdb_storage::Result<UnitOutput>> + use<'a> {
    let cipher = cipher_from_material(material, deadline);
    async move {
        let result = operation.apply_async(&cipher?, name).await;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        result
    }
}

fn cipher_from_material(
    material: &mut [u8; KEY_BYTES],
    deadline: Instant,
) -> rtdb_storage::Result<Cipher> {
    let cipher = if Instant::now() < deadline {
        Cipher::new(material).map_err(key_error)
    } else {
        Err(expired())
    };
    material.fill(0);
    cipher
}

fn local_scope_closed(path: &Path) -> Result<bool> {
    match fs::read(path) {
        Ok(marker) if marker == NAMESPACE_CLOSED => Ok(true),
        Ok(_) => Err(super::malformed()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(super::io(error)),
    }
}

impl LocalKeyService {
    pub(super) async fn use_local_unit(
        &self,
        slot: UnitSlot,
        name: ObjectKey,
        operation: UnitOperation,
        io: &Arc<IoRegion>,
    ) -> rtdb_storage::Result<UnitOutput> {
        let service = self.clone();
        let deadline = Instant::now() + OPERATION_LIMIT;
        let result = io
            .run_blocking(move || {
                let vault = service.archive_vault().map_err(key_error)?;
                if matches!(operation, UnitOperation::Grant) {
                    let custody = Arc::new(vault.hold_local_unit_delivery(&slot)?);
                    return Ok(UnitOutput::HeldGrant { until: None, custody });
                }
                vault.with_local_slot(&slot, operation.provisions(), deadline, |material| {
                    with_material(material, deadline, |key| operation.apply(key, &name))
                })
            })
            .await;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        result
    }

    pub(super) fn hold_local_unit_delivery(&self, slot: &UnitSlot) -> rtdb_storage::Result<(File, File)> {
        let scope = self.path(&slot.scope.namespace()).map_err(key_error)?;
        let scope_hold = self.lock_key_shared(&scope).map_err(key_error)?;
        if local_scope_closed(&scope).map_err(key_error)? {
            return Err(Error::ErasedUnderView);
        }
        let path = self.path(&slot.id()).map_err(key_error)?;
        let slot_hold = self.lock_key_shared(&path).map_err(key_error)?;
        let mut material = self.read_or_create_key(&path, false).map_err(key_error)?;
        material.fill(0);
        Ok((scope_hold, slot_hold))
    }

    pub(super) fn with_local_slot<T>(
        &self,
        slot: &UnitSlot,
        provision: bool,
        deadline: Instant,
        operation: impl FnOnce([u8; KEY_BYTES]) -> rtdb_storage::Result<T>,
    ) -> rtdb_storage::Result<T> {
        let scope = self.path(&slot.scope.namespace()).map_err(key_error)?;
        let gate = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(scope.with_extension("lock"))
            .map_err(super::io)
            .map_err(key_error)?;
        gate.lock_shared().map_err(super::io).map_err(key_error)?;
        if local_scope_closed(&scope).map_err(key_error)? {
            return Err(Error::ErasedUnderView);
        }
        let path = self.path(&slot.id()).map_err(key_error)?;
        let _lock = self.lock_key(&path).map_err(key_error)?;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let material = self
            .read_or_create_key(&path, provision)
            .map_err(key_error)?;
        operation(material)
    }

    pub(super) async fn withdraw_local_scope(
        &self,
        scope: UnitScope,
        io: &Arc<IoRegion>,
    ) -> Result<()> {
        let service = self.clone();
        io.run_blocking(move || {
            let complete = || {
                let vault = service.archive_vault()?;
                let namespace = scope.namespace();
                let marker = vault.path(&namespace)?;
                let _gate = vault.lock_key(&marker)?;
                if !local_scope_closed(&marker)? {
                    vault.publish(&marker, NAMESPACE_CLOSED)?;
                }
                let prefix = format!("{namespace}-");
                let mut slots = std::collections::BTreeSet::new();
                for entry in fs::read_dir(&vault.directory).map_err(super::io)? {
                    let entry = entry.map_err(super::io)?;
                    let path = entry.path();
                    let Some(id) = path.file_stem().and_then(|name| name.to_str()) else {
                        continue;
                    };
                    let Some(unit) = id.strip_prefix(&prefix) else {
                        continue;
                    };
                    if unit.len() == 64 && unit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                        slots.insert(vault.path(id)?);
                    }
                }
                // The namespace lock excludes provisioning while the vault
                // reconciles slots, including slots with only a pending write.
                for path in slots {
                    let _lock = vault.lock_key(&path)?;
                    super::archive::withdraw_locked(&vault, &path, None)?;
                }
                vault.sync_directory()
            };
            Ok(complete())
        })
        .await??;
        Ok(())
    }

    pub(super) async fn withdraw_local_unit(
        &self,
        slot: UnitSlot,
        io: &Arc<IoRegion>,
    ) -> Result<()> {
        let service = self.clone();
        io.run_blocking(move || {
            let complete = || {
                let vault = service.archive_vault()?;
                let scope = vault.path(&slot.scope.namespace())?;
                let _gate = vault.lock_key(&scope)?;
                let path = vault.path(&slot.id())?;
                let _lock = vault.lock_key(&path)?;
                super::archive::withdraw_locked(&vault, &path, None)
            };
            Ok(complete())
        })
        .await??;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use crate::store::EncryptingStore;
    use rtdb_storage::{MemoryStore, ObjectStore};
    use uuid::Uuid;

    #[tokio::test]
    async fn withdrawal_survives_reopen_and_leaves_the_resealed_successor_readable() -> Result<()> {
        let directory = tempfile::tempdir().unwrap();
        let io = IoRegion::new();
        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::new(directory.path())?);
        let placement = ordered_logkeeper::ordered::Placement {
            deployment: Uuid::new_v4(),
            incarnation: Uuid::new_v4(),
            group: Uuid::new_v4(),
            generation: 1,
        };
        let original_scope = UnitScope::new(placement, b"serving", b"epoch-1");
        let successor_scope = UnitScope::new(placement, b"checkpoint", b"revision-2");
        let original_ledger = UnitLedger::new(Arc::clone(&keys), original_scope, Arc::clone(&io));
        let successor_ledger = UnitLedger::new(keys, successor_scope, Arc::clone(&io));
        let original_media: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let successor_media: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let original =
            EncryptingStore::with_units(Arc::clone(&original_media), Arc::new(original_ledger.clone()));
        let successor = EncryptingStore::with_units(Arc::clone(&successor_media), Arc::new(successor_ledger));
        let erased = ObjectKey::new("tables/docs/data/l00-rc-b00.arrow")?;
        let survivor = ObjectKey::new("tables/docs/data/l00-rc-b01.arrow")?;
        let body = Bytes::from_static(b"retained document");
        original.put(&erased, body.clone()).await?;
        original.put(&survivor, body.clone()).await?;
        successor.put(&erased, body.clone()).await?;

        let retained_ciphertext = original_media.get(&erased).await?;
        assert_ne!(retained_ciphertext, successor_media.get(&erased).await?);
        assert_eq!(original.get(&erased).await?, body);

        original_ledger.withdraw(&erased).await?;
        let reopened = UnitLedger::new(
            Arc::new(LocalKeyService::new(directory.path())?),
            original_scope,
            Arc::clone(&io),
        );
        let reopened = EncryptingStore::with_units(original_media, Arc::new(reopened));
        assert!(matches!(
            reopened.get(&erased).await,
            Err(Error::ErasedUnderView)
        ));
        assert!(matches!(
            reopened.put(&erased, body.clone()).await,
            Err(Error::ErasedUnderView)
        ));
        assert_eq!(reopened.get(&survivor).await?, body);
        assert_eq!(successor.get(&erased).await?, body);

        let orphan = ObjectKey::new("unpublished")?;
        original_ledger
            .operate(&orphan, UnitOperation::Seal(body.clone()))
            .await?;
        original_ledger.withdraw_scope().await?;
        original_ledger.withdraw_scope().await?;
        assert!(matches!(
            reopened.get(&survivor).await,
            Err(Error::ErasedUnderView)
        ));
        assert!(matches!(
            reopened.put(&orphan, body.clone()).await,
            Err(Error::ErasedUnderView)
        ));
        assert_eq!(successor.get(&erased).await?, body);
        Ok(())
    }
}

#[cfg(test)]
mod publication_tests {
    use super::*;
    use bytes::Bytes;

    #[tokio::test]
    async fn closing_one_original_residence_withdraws_its_orphan_without_retiring_another() -> Result<()> {
        let volume = tempfile::tempdir().unwrap();
        let keys = LocalKeyService::new(volume.path())?;
        let io = IoRegion::new();
        let domain = UnitScope::directory_serving("tenant", "lineage");
        let first = UnitScope::publication_origin("first");
        let second = UnitScope::publication_origin("second");
        let name = ObjectKey::new("blocks/b00.binpb")?;
        let original = rtdb_storage::sealing::PublicationSealing::new(
            keys.retained_unit_ledger(domain, Arc::clone(&io))?, first, |_| true,
        );
        let fork = rtdb_storage::sealing::PublicationSealing::new(
            keys.retained_unit_ledger(domain, Arc::clone(&io))?, second, |_| true,
        );
        let orphan = original.seal(&name, Bytes::from_static(b"unpublished")).await?;
        let live = fork.seal(&name, Bytes::from_static(b"survivor")).await?;
        assert_eq!(fork.open(&name, orphan.clone()).await?.as_ref(), b"unpublished");
        keys.withdraw_unit_scope(domain.publication_scope(first), &io).await?;
        assert!(matches!(fork.open(&name, orphan).await, Err(Error::ErasedUnderView)));
        assert_eq!(fork.open(&name, live).await?.as_ref(), b"survivor");
        Ok(())
    }
}
