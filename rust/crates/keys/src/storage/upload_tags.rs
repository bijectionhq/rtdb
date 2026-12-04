//! Upload tags (SPEC r4 §6.3): before a writer of database `D` under writer epoch `S`, or a worker on its behalf, uploads a
//! published object or a catalog page sealed under the publication keyring `K` of the fork family `L`, it writes
//! `tags/<D>/<S>/<L>.<K>/<key>`; an object sealed under no keyring, such as a root object, is tagged `tags/<D>/<S>/-/<key>`.
//!
//! Collection keeps a tagged object that no walked root reaches while `S` may still be `D`'s writer, and while a
//! `Publish` naming it waits for a root; once a root reaches it the tag goes and reachability alone governs it.
//! A tag names its keyring so that collection can retire the keyring of a publication abandoned before it was published,
//! whose objects no root ever reaches.
//!
//! An erase job of `D` tags its uploads `tags/<D>/erase-pending/...` instead, whatever `D`'s writer epoch: collection never
//! deletes one until the job's keyring compare-and-swap has named it and the job has re-tagged it
//! `tags/<D>/erase-named/...`, or until `D` is disposed.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_types::store::Error as StorageError;
use crate::storage::sealing::Passthrough;
use rtdb_types::store::ObjectKey;
use crate::storage::ObjectStore;
use rtdb_types::{Result, kernel::{KeyringId, LineageId}};
use uuid::Uuid;

const TAGS: &str = "tags";

/// What a unit writer records before it uploads a published object or a catalog page: the writer epoch the bytes are written
/// for, so collection keeps them until a root reaches them or that writer epoch is known to have ended (SPEC r4 §6.3), and
/// the keyring `ring` they are sealed under, so collection retires it once it deletes them unpublished.
#[async_trait]
pub trait UploadTag: Send + Sync {
    async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> rtdb_types::store::Result<()>;
}

/// The tag every upload for `database` under writer epoch `epoch` carries; with no writer epoch, every upload is refused.
pub struct WriterUploadTag {
    store: Arc<dyn ObjectStore>,
    database: Uuid,
    epoch: Option<u64>,
}

impl WriterUploadTag {
    pub fn new(store: Arc<dyn ObjectStore>, database: Uuid, epoch: Option<u64>) -> Arc<Self> {
        Arc::new(Self { store, database, epoch })
    }
}

/// The prefix of `database`'s tags, which its disposal sweeps: a disposed database's writer epochs have all ended.
pub fn prefix(database: Uuid) -> String {
    format!("{TAGS}/{}", database.simple())
}

pub fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N { return None; }
    let mut bytes = [0; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
    }
    Some(bytes)
}

const UNSEALED: &str = "-";
const ERASE_PENDING: &str = "erase-pending";
const ERASE_NAMED: &str = "erase-named";

/// What keeps a tagged object from collection while no root reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TagWriter {
    /// A writer's epoch, or a worker's on its behalf: kept while that writer epoch may still be the database's writer.
    Epoch(u64),
    /// An erase job's upload that no keyring successor names yet: kept until one does, or until the issuer is disposed.
    ErasePending,
    /// An erase job's upload that a keyring successor names: reachability through that successor governs it.
    EraseNamed,
}

impl TagWriter {
    fn segment(self) -> String {
        match self {
            Self::Epoch(epoch) => format!("{epoch:020}"),
            Self::ErasePending => ERASE_PENDING.to_owned(),
            Self::EraseNamed => ERASE_NAMED.to_owned(),
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            ERASE_PENDING => Some(Self::ErasePending),
            ERASE_NAMED => Some(Self::EraseNamed),
            epoch => epoch.parse().ok().map(Self::Epoch),
        }
    }
}

fn tag_key(database: Uuid, db_writer: TagWriter, ring: Option<KeyringId>, key: &ObjectKey) -> std::result::Result<Passthrough, StorageError> {
    let ring = ring.map_or_else(|| UNSEALED.to_owned(), |ring| format!("{}.{}", hex(&ring.lineage.0), hex(&ring.keyring)));
    Passthrough::upload_tag(&format!("{}/{}/{ring}/{}", database.simple(), db_writer.segment(), key.as_str()))
}

async fn put_tag(store: &dyn ObjectStore, tag: &Passthrough) -> std::result::Result<(), StorageError> {
    match tag.write(store, Bytes::new()).await {
        Ok(_) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error),
    }
}

/// The keyring a tag names: `Some(None)` for an object sealed under none, `None` for a malformed segment.
fn parse_ring(text: &str) -> Option<Option<KeyringId>> {
    if text == UNSEALED { return Some(None); }
    let (lineage, keyring) = text.split_once('.')?;
    Some(Some(KeyringId { lineage: LineageId(unhex(lineage)?), keyring: unhex(keyring)? }))
}

#[async_trait]
impl UploadTag for WriterUploadTag {
    async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> rtdb_types::store::Result<()> {
        let epoch = self.epoch.ok_or_else(|| StorageError::Task(format!("{key} is uploaded only under a writer's epoch")))?;
        put_tag(self.store.as_ref(), &tag_key(self.database, TagWriter::Epoch(epoch), Some(ring), key)?).await
    }
}

/// Passive: the uploads of one erase job pass of `issuer`, owned by the pass. Each is tagged pending before it is
/// written, and [`Self::name_all`] re-tags them once the pass's keyring compare-and-swap has named them.
pub struct EraseUploads {
    store: Arc<dyn ObjectStore>,
    issuer: Uuid,
    uploaded: std::sync::Mutex<Vec<(ObjectKey, KeyringId)>>,
}

impl EraseUploads {
    pub fn new(store: Arc<dyn ObjectStore>, issuer: Uuid) -> Arc<Self> {
        Arc::new(Self { store, issuer, uploaded: std::sync::Mutex::new(Vec::new()) })
    }

    /// Re-tags every upload of the pass as named: the named tag is written before the pending one goes, so no reading
    /// of the tags finds the object untagged.
    pub async fn name_all(&self) -> Result<()> {
        let uploaded = std::mem::take(&mut *self.uploaded.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        for (key, ring) in uploaded {
            put_tag(self.store.as_ref(), &tag_key(self.issuer, TagWriter::EraseNamed, Some(ring), &key)?).await?;
            crate::storage::versioned::delete_missing_ok(self.store.as_ref(), tag_key(self.issuer, TagWriter::ErasePending, Some(ring), &key)?.key()).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl UploadTag for EraseUploads {
    async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> rtdb_types::store::Result<()> {
        put_tag(self.store.as_ref(), &tag_key(self.issuer, TagWriter::ErasePending, Some(ring), key)?).await?;
        self.uploaded.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push((key.clone(), ring));
        Ok(())
    }
}

/// One tag on an object: the database it was uploaded for, what keeps it, the keyring it is sealed under if any, and
/// the tag's own key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tag {
    pub database: Uuid,
    pub db_writer: TagWriter,
    pub ring: Option<KeyringId>,
    pub key: ObjectKey,
}

/// Writes `database`'s tag for `key`, an object sealed under no keyring, under writer epoch `epoch`, before `key` is uploaded.
pub async fn tag(store: &dyn ObjectStore, database: Uuid, epoch: u64, key: &ObjectKey) -> Result<()> {
    Ok(put_tag(store, &tag_key(database, TagWriter::Epoch(epoch), None, key)?).await?)
}

/// Every object `database` tagged, with its tags: one listing of its own prefix.
pub async fn of(store: &dyn ObjectStore, database: Uuid) -> Result<BTreeMap<ObjectKey, Vec<Tag>>> {
    let mut tagged: BTreeMap<ObjectKey, Vec<Tag>> = BTreeMap::new();
    for object in store.list(Some(&ObjectKey::new(prefix(database))?)).await? {
        let mut parts = object.key.as_str().splitn(5, '/');
        let (Some(TAGS), Some(database), Some(db_writer), Some(ring), Some(tagged_key)) =
            (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) else { continue };
        let (Ok(database), Some(db_writer), Some(ring), Ok(tagged_key)) =
            (Uuid::try_parse(database), TagWriter::parse(db_writer), parse_ring(ring), ObjectKey::new(tagged_key.to_owned())) else { continue };
        tagged.entry(tagged_key).or_default().push(Tag { database, db_writer, ring, key: object.key });
    }
    Ok(tagged)
}

/// Whether `database` holds a tag of a writer epoch before `epoch`: one listing of its own prefix.
pub async fn any_before(store: &dyn ObjectStore, database: Uuid, epoch: u64) -> Result<bool> {
    Ok(of(store, database).await?.values().flatten().any(|tag| matches!(tag.db_writer, TagWriter::Epoch(tagged) if tagged < epoch)))
}

/// Removes `tags`, once a root reaches their object or the object is gone.
pub async fn untag(store: &dyn ObjectStore, tags: &[Tag]) -> Result<()> {
    for tag in tags {
        crate::storage::versioned::delete_missing_ok(store, &tag.key).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_tag_names_the_keyring_its_object_is_sealed_under() {
        let store: Arc<dyn ObjectStore> = Arc::new(crate::storage::memory_store::MemoryStore::default());
        let (database, ring) = (Uuid::from_bytes([1; 16]), KeyringId { lineage: LineageId([2; 16]), keyring: [3; 16] });
        let object = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        WriterUploadTag::new(Arc::clone(&store), database, Some(7)).tag(&object, ring).await.unwrap();

        let tags = &of(store.as_ref(), database).await.unwrap()[&object];
        assert_eq!((tags.len(), tags[0].database, tags[0].db_writer, tags[0].ring), (1, database, TagWriter::Epoch(7), Some(ring)));

        let root = ObjectKey::new(format!("db/{database}/roots/00000000000000000001")).unwrap();
        tag(store.as_ref(), database, 8, &root).await.unwrap();
        assert_eq!(of(store.as_ref(), database).await.unwrap()[&root][0].ring, None, "a root object is sealed under no keyring");
    }

    #[tokio::test]
    async fn an_erase_upload_is_pending_until_its_pass_names_it() {
        let store: Arc<dyn ObjectStore> = Arc::new(crate::storage::memory_store::MemoryStore::default());
        let (issuer, ring) = (Uuid::from_bytes([1; 16]), KeyringId { lineage: LineageId([2; 16]), keyring: [3; 16] });
        let object = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        let uploads = EraseUploads::new(Arc::clone(&store), issuer);
        uploads.tag(&object, ring).await.unwrap();
        let db_writers = |tags: BTreeMap<ObjectKey, Vec<Tag>>| tags[&object].iter().map(|tag| tag.db_writer).collect::<Vec<_>>();
        assert_eq!(db_writers(of(store.as_ref(), issuer).await.unwrap()), [TagWriter::ErasePending]);
        assert!(!any_before(store.as_ref(), issuer, u64::MAX).await.unwrap(), "an erase upload belongs to no writer epoch");

        uploads.name_all().await.unwrap();
        assert_eq!(db_writers(of(store.as_ref(), issuer).await.unwrap()), [TagWriter::EraseNamed]);
    }
}
