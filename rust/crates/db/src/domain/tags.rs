//! Tenure tags (SPEC r4 §6.3): before a writer of database `D` under tenure `S`, or a worker on its behalf, uploads a
//! published object or a catalog page sealed under the publication keyring `K` of the fork family `L`, it writes
//! `tags/<D>/<S>/<L>.<K>/<key>`; an object sealed under no keyring, such as a root object, is tagged `tags/<D>/<S>/-/<key>`.
//!
//! Collection keeps a tagged object that no walked root reaches while `S` may still be `D`'s writer, and while a
//! `Publish` naming it waits for a root; once a root reaches it the tag goes and reachability alone governs it.
//! A tag names its keyring so that collection can retire the keyring of a publication abandoned before it was published,
//! whose objects no root ever reaches.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_storage::{Error as StorageError, sealing::unit_store::UploadTag};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::{Result, kernel::{KeyringId, LineageId}};
use uuid::Uuid;

pub(crate) const TAGS: &str = "tags";

/// The tag every upload for `database` under tenure `epoch` carries; with no tenure, every upload is refused.
pub(crate) struct TenureTag {
    store: Arc<dyn ObjectStore>,
    database: Uuid,
    epoch: Option<u64>,
}

impl TenureTag {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, database: Uuid, epoch: Option<u64>) -> Arc<Self> {
        Arc::new(Self { store, database, epoch })
    }
}

/// The prefix of `database`'s tags, which its disposal sweeps: a disposed database's tenures have all ended.
pub(crate) fn prefix(database: Uuid) -> String {
    format!("{TAGS}/{}", database.simple())
}

pub(crate) fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N { return None; }
    let mut bytes = [0; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
    }
    Some(bytes)
}

const UNSEALED: &str = "-";

fn tag_key(database: Uuid, epoch: u64, ring: Option<KeyringId>, key: &ObjectKey) -> std::result::Result<ObjectKey, StorageError> {
    let ring = ring.map_or_else(|| UNSEALED.to_owned(), |ring| format!("{}.{}", hex(&ring.lineage.0), hex(&ring.keyring)));
    ObjectKey::new(format!("{TAGS}/{}/{epoch:020}/{ring}/{}", database.simple(), key.as_str()))
}

/// The keyring a tag names: `Some(None)` for an object sealed under none, `None` for a malformed segment.
fn parse_ring(text: &str) -> Option<Option<KeyringId>> {
    if text == UNSEALED { return Some(None); }
    let (lineage, keyring) = text.split_once('.')?;
    Some(Some(KeyringId { lineage: LineageId(unhex(lineage)?), keyring: unhex(keyring)? }))
}

#[async_trait]
impl UploadTag for TenureTag {
    async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> rtdb_storage::Result<()> {
        let epoch = self.epoch.ok_or_else(|| StorageError::Task(format!("{key} is uploaded only under a writer's tenure")))?;
        match self.store.put(&tag_key(self.database, epoch, Some(ring), key)?, Bytes::new()).await {
            Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

/// One tag on an object: the database and tenure it was uploaded for, the keyring it is sealed under if any, and the
/// tag's own key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tag {
    pub(crate) database: Uuid,
    pub(crate) epoch: u64,
    pub(crate) ring: Option<KeyringId>,
    pub(crate) key: ObjectKey,
}

/// Writes `database`'s tag for `key`, an object sealed under no keyring, under tenure `epoch`, before `key` is uploaded.
pub(crate) async fn tag(store: &dyn ObjectStore, database: Uuid, epoch: u64, key: &ObjectKey) -> Result<()> {
    match store.put(&tag_key(database, epoch, None, key)?, Bytes::new()).await {
        Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every object `database` tagged, with its tags: one listing of its own prefix.
pub(crate) async fn of(store: &dyn ObjectStore, database: Uuid) -> Result<BTreeMap<ObjectKey, Vec<Tag>>> {
    let mut tagged: BTreeMap<ObjectKey, Vec<Tag>> = BTreeMap::new();
    for object in store.list(Some(&ObjectKey::new(prefix(database))?)).await? {
        let mut parts = object.key.as_str().splitn(5, '/');
        let (Some(TAGS), Some(database), Some(epoch), Some(ring), Some(tagged_key)) =
            (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) else { continue };
        let (Ok(database), Ok(epoch), Some(ring), Ok(tagged_key)) =
            (Uuid::try_parse(database), epoch.parse::<u64>(), parse_ring(ring), ObjectKey::new(tagged_key.to_owned())) else { continue };
        tagged.entry(tagged_key).or_default().push(Tag { database, epoch, ring, key: object.key });
    }
    Ok(tagged)
}

/// Whether `database` holds a tag of a tenure before `epoch`: one listing of its own prefix.
pub(crate) async fn any_before(store: &dyn ObjectStore, database: Uuid, epoch: u64) -> Result<bool> {
    Ok(of(store, database).await?.values().flatten().any(|tag| tag.epoch < epoch))
}

/// Removes `tags`, once a root reaches their object or the object is gone.
pub(crate) async fn untag(store: &dyn ObjectStore, tags: &[Tag]) -> Result<()> {
    for tag in tags {
        super::versioned::delete_missing_ok(store, &tag.key).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_tag_names_the_keyring_its_object_is_sealed_under() {
        let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::MemoryStore::default());
        let (database, ring) = (Uuid::from_bytes([1; 16]), KeyringId { lineage: LineageId([2; 16]), keyring: [3; 16] });
        let object = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        TenureTag::new(Arc::clone(&store), database, Some(7)).tag(&object, ring).await.unwrap();

        let tags = &of(store.as_ref(), database).await.unwrap()[&object];
        assert_eq!((tags.len(), tags[0].database, tags[0].epoch, tags[0].ring), (1, database, 7, Some(ring)));

        let root = ObjectKey::new(format!("db/{database}/roots/00000000000000000001")).unwrap();
        tag(store.as_ref(), database, 8, &root).await.unwrap();
        assert_eq!(of(store.as_ref(), database).await.unwrap()[&root][0].ring, None, "a root object is sealed under no keyring");
    }
}
