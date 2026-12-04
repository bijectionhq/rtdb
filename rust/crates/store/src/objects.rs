use bytes::Bytes;
use rtdb_crypt::{Context, ServicePlaintext};
use rtdb_format::db_log::{ObjectId, ObjectKind};
use rtdb_storage::{ObjectObservation, ObjectVersionHold};
use rtdb_types::{Anomaly, PhysicalObjectPublication, PhysicalObjectVersion, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{DatabaseKeys, ObjectKey, ObjectStore};

/// Owns allocation for one newly acquired database writer epoch.
/// The writer creates this once after acquiring the epoch and acquires a higher epoch on restart.
pub struct WriterObjects {
    database: Uuid,
    epoch: u64,
    next: Option<u64>,
}

impl WriterObjects {
    pub fn new(database: Uuid, epoch: u64) -> Self {
        Self {
            database,
            epoch,
            next: Some(0),
        }
    }

    pub async fn file(
        &mut self,
        keys: &DatabaseKeys,
        generation: u64,
        data: &[u8],
    ) -> Result<PreparedObject> {
        self.prepare(keys, generation, ObjectKind::File, data).await
    }

    pub fn reserve_file(&mut self) -> Result<ReservedFile> {
        Ok(ReservedFile(self.allocate(ObjectKind::File)?))
    }

    async fn prepare(
        &mut self,
        keys: &DatabaseKeys,
        generation: u64,
        kind: ObjectKind,
        data: &[u8],
    ) -> Result<PreparedObject> {
        seal(keys, generation, self.allocate(kind)?, data).await
    }

    fn allocate(&mut self, kind: ObjectKind) -> Result<ObjectId> {
        let seq = self.next.ok_or_else(|| {
            Anomaly::fault(
                "rtdb.store/sequence-exhausted",
                "Writer object sequence exhausted",
            )
        })?;
        self.next = seq.checked_add(1);
        Ok(ObjectId {
            database: self.database,
            kind,
            epoch: self.epoch,
            seq,
            digest: [0; 32],
        })
    }
}

pub struct ReservedFile(ObjectId);

impl ReservedFile {
    pub async fn seal(self, keys: &DatabaseKeys, generation: u64, contents: &[u8]) -> Result<PreparedObject> {
        seal(keys, generation, self.0, contents).await
    }

    pub fn seal_run_pack(self, ciphertext: Bytes) -> PreparedObject {
        prepared(self.0, ciphertext)
    }
}

async fn seal(keys: &DatabaseKeys, generation: u64, id: ObjectId, data: &[u8]) -> Result<PreparedObject> {
    require_database(keys, id)?;
    let bytes = keys.seal(generation, context(id), data).await?;
    Ok(prepared(id, bytes.into()))
}

fn prepared(mut id: ObjectId, bytes: Bytes) -> PreparedObject {
    id.digest = Sha256::digest(&bytes).into();
    PreparedObject { id, bytes }
}

/// An allocation and its immutable bytes, reusable for a retry of the same put.
pub struct PreparedObject {
    id: ObjectId,
    bytes: Bytes,
}

impl PreparedObject {
    pub fn id(&self) -> ObjectId {
        self.id
    }

    pub fn ciphertext(&self) -> &Bytes {
        &self.bytes
    }

    pub async fn put(&self, store: &dyn ObjectStore) -> Result<()> {
        let key = key(self.id)?;
        store
            .put(&key, self.bytes.clone())
            .await
            .map_err(Anomaly::from)
    }

    pub async fn put_observed(&self, store: &dyn ObjectStore) -> Result<(usize, Option<PhysicalObjectVersion>)> {
        let version = match store.write(&key(self.id)?, self.bytes.clone(), rtdb_storage::Precondition::AbsentOrIdentical).await? {
            None => None,
            Some(PhysicalObjectPublication::Version(version)) => Some(version),
            Some(PhysicalObjectPublication::Terminal(_)) => {
                return Err(Anomaly::unsupported("rtdb.store/ranked-publication",
                    "Ranked catalogue storage requires a matching read-response publication"));
            }
        };
        Ok((self.bytes.len(), version))
    }
}

pub async fn read_file(store: &dyn ObjectStore, keys: &DatabaseKeys, id: ObjectId) -> Result<ServicePlaintext> {
    require_kind(id, ObjectKind::File)?;
    read(store, keys, id).await
}

/// Verify a fresh immutable file read within a ciphertext size budget.
pub async fn read_file_bounded(
    store: &dyn ObjectStore, keys: &DatabaseKeys, id: ObjectId, max_bytes: usize,
) -> Result<ServicePlaintext> {
    require_kind(id, ObjectKind::File)?;
    let key = key(id)?;
    let size = usize::try_from(store.head_fresh(&key).await?.size).ok();
    let size = size.filter(|size| *size <= max_bytes).ok_or_else(|| {
        Anomaly::unsupported("rtdb.store/file-size", "The encrypted file exceeds the read budget")
    })?;
    let bytes = store.get_fresh_exact(&key, size).await?;
    open(keys, id, &bytes).await
}

pub async fn read_observed_file(store: &dyn ObjectStore, keys: &DatabaseKeys, id: ObjectId,
    length: usize, expected_version: Option<&PhysicalObjectVersion>) -> Result<ServicePlaintext> {
    require_kind(id, ObjectKind::File)?;
    let observed = store.observe_fresh_exact(&key(id)?, length).await?;
    if observed.version.as_ref() != expected_version {
        return Err(Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.store/ranked-publication",
            "The selected file has a different provider version"));
    }
    open(keys, id, &observed.value).await
}

/// Authenticates the bounded file version returned by the supplied store.
/// When `hold` is supplied, verifies the hold on that version.
pub async fn read_versioned_file(
    store: &dyn ObjectStore, keys: &DatabaseKeys, id: ObjectId, limit: usize, hold: Option<&dyn ObjectVersionHold>,
) -> Result<(ServicePlaintext, PhysicalObjectVersion)> {
    require_kind(id, ObjectKind::File)?;
    read_versioned(store, keys, id, limit, hold).await
}

async fn read_versioned(
    store: &dyn ObjectStore, keys: &DatabaseKeys, id: ObjectId, limit: usize, hold: Option<&dyn ObjectVersionHold>,
) -> Result<(ServicePlaintext, PhysicalObjectVersion)> {
    let key = key(id)?;
    let (bytes, version) = read_versioned_bytes(store, &key, limit, hold).await?;
    Ok((open(keys, id, &bytes).await?, version))
}

pub(crate) async fn read_versioned_bytes(
    store: &dyn ObjectStore, key: &ObjectKey, limit: usize, hold: Option<&dyn ObjectVersionHold>,
) -> Result<(Bytes, PhysicalObjectVersion)> {
    let size = usize::try_from(store.head_fresh(key).await?.size).ok().filter(|size| *size <= limit)
        .ok_or_else(|| Anomaly::unsupported("rtdb.store/file-size", "The encrypted object exceeds the read budget"))?;
    let ObjectObservation { value, version } = store.observe_fresh_exact(key, size).await?;
    let version = version.ok_or_else(|| Anomaly::unsupported(
        "rtdb.store/backup-object-version", "The provider did not identify an immutable version of the backup object",
    ))?;
    if let Some(hold) = hold {
        hold.require_held(key, &version).await?;
    }
    Ok((value, version))
}

async fn read(store: &dyn ObjectStore, keys: &DatabaseKeys, id: ObjectId) -> Result<ServicePlaintext> {
    let bytes = store.get(&key(id)?).await.map_err(Anomaly::from)?;
    open(keys, id, &bytes).await
}

async fn open(keys: &DatabaseKeys, id: ObjectId, bytes: &[u8]) -> Result<ServicePlaintext> {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    if id.digest != digest {
        return Err(Anomaly::fault(
            "rtdb.store/object-digest",
            format!("Digest mismatch for object {id}"),
        ));
    }
    require_database(keys, id)?;
    keys.open(context(id), bytes).await
}

fn require_database(keys: &DatabaseKeys, id: ObjectId) -> Result<()> {
    if keys.database() != id.database {
        return Err(Anomaly::fault("rtdb.store/object-database", format!("Object {id} belongs to another database")));
    }
    Ok(())
}

pub(super) fn key(id: ObjectId) -> Result<ObjectKey> {
    ObjectKey::new(id.to_string()).map_err(Anomaly::from)
}

pub(super) fn require_kind(id: ObjectId, kind: ObjectKind) -> Result<()> {
    if id.kind != kind {
        return Err(Anomaly::fault(
            "rtdb.store/object-kind",
            format!("Unexpected object kind for {id}"),
        ));
    }
    Ok(())
}

fn context(id: ObjectId) -> Context {
    let ObjectId {
        kind, epoch, seq, ..
    } = id;
    match kind {
        ObjectKind::File => Context::File { epoch, seq },
        ObjectKind::Manifest => Context::Manifest { epoch, seq },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_crypt::LocalKeyService;
    use rtdb_types::kernel::DatabaseId;

    use super::*;

    async fn keys(database: Uuid) -> DatabaseKeys {
        let keys = DatabaseKeys::new(Arc::new(LocalKeyService::default()), database, DatabaseId([5; 32]));
        keys.create(0).await.unwrap();
        keys
    }
    use crate::MemoryStore;

    #[tokio::test]
    async fn objects_allocate_fresh_slots_and_verify_ciphertext_before_opening() {
        let store = MemoryStore::default();
        let database = Uuid::from_u128(5);
        let kms = keys(database).await;
        let mut writer = WriterObjects::new(database, 1);

        let first = writer.file(&kms, 0, b"data").await.unwrap();
        let second = writer.file(&kms, 0, b"data").await.unwrap();
        assert_eq!((first.id().epoch, first.id().seq), (1, 0));
        assert_eq!((second.id().epoch, second.id().seq), (1, 1));
        first.put(&store).await.unwrap();
        first.put(&store).await.unwrap();
        second.put(&store).await.unwrap();
        assert_eq!(
            &*read_file(&store, &kms, first.id()).await.unwrap().bytes,
            b"data"
        );

        let mut successor = WriterObjects::new(database, 2);
        let third = successor.file(&kms, 0, b"data").await.unwrap();
        assert_eq!((third.id().epoch, third.id().seq), (2, 0));
        assert_ne!(third.id(), first.id());

        let key = key(first.id()).unwrap();
        store.delete(&key).await.unwrap();
        store.put(&key, second.bytes).await.unwrap();
        assert!(matches!(
            read_file(&store, &kms, first.id()).await,
            Err(error) if error.code == "rtdb.store/object-digest"
        ));
    }

    #[tokio::test]
    async fn objects_never_wrap_the_sequence_counter() {
        let database = Uuid::from_u128(5);
        let mut writer = WriterObjects {
            database,
            epoch: 1,
            next: Some(u64::MAX),
        };
        let kms = keys(database).await;

        assert_eq!(writer.file(&kms, 0, b"a").await.unwrap().id().seq, u64::MAX);
        assert!(matches!(
            writer.file(&kms, 0, b"b").await,
            Err(error) if error.code == "rtdb.store/sequence-exhausted"
        ));
    }
}
