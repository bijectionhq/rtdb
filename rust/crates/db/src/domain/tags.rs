//! Tenure tags (SPEC r4 §6.3): before a writer of database `D` under tenure `S`, or a worker on its behalf, uploads a
//! published object or a catalog page, it writes `tags/<D>/<S>/<key>`.
//!
//! Collection keeps a tagged object that no walked root reaches while `S` may still be `D`'s writer, and while a
//! `Publish` naming it waits for a root; once a root reaches it the tag goes and reachability alone governs it.

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_storage::{Error as StorageError, sealing::unit_store::UploadTag};
use rtdb_store::{ObjectKey, ObjectStore};
use rtdb_types::Result;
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

fn tag_key(database: Uuid, epoch: u64, key: &ObjectKey) -> std::result::Result<ObjectKey, StorageError> {
    ObjectKey::new(format!("{TAGS}/{}/{epoch:020}/{}", database.simple(), key.as_str()))
}

#[async_trait]
impl UploadTag for TenureTag {
    async fn tag(&self, key: &ObjectKey) -> rtdb_storage::Result<()> {
        let epoch = self.epoch.ok_or_else(|| StorageError::Task(format!("{key} is uploaded only under a writer's tenure")))?;
        match self.store.put(&tag_key(self.database, epoch, key)?, Bytes::new()).await {
            Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

/// One tag on an object: the database and tenure it was uploaded for, and the tag's own key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tag {
    pub(crate) database: Uuid,
    pub(crate) epoch: u64,
    pub(crate) key: ObjectKey,
}

/// Writes `database`'s tag for `key` under tenure `epoch`, before `key` is uploaded.
pub(crate) async fn tag(store: &dyn ObjectStore, database: Uuid, epoch: u64, key: &ObjectKey) -> Result<()> {
    match store.put(&tag_key(database, epoch, key)?, Bytes::new()).await {
        Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every object `database` tagged, with its tags: one listing of its own prefix.
pub(crate) async fn of(store: &dyn ObjectStore, database: Uuid) -> Result<BTreeMap<ObjectKey, Vec<Tag>>> {
    let mut tagged: BTreeMap<ObjectKey, Vec<Tag>> = BTreeMap::new();
    for object in store.list(Some(&ObjectKey::new(prefix(database))?)).await? {
        let mut parts = object.key.as_str().splitn(4, '/');
        let (Some(TAGS), Some(database), Some(epoch), Some(tagged_key)) = (parts.next(), parts.next(), parts.next(), parts.next()) else { continue };
        let (Ok(database), Ok(epoch), Ok(tagged_key)) = (Uuid::try_parse(database), epoch.parse::<u64>(), ObjectKey::new(tagged_key.to_owned())) else { continue };
        tagged.entry(tagged_key).or_default().push(Tag { database, epoch, key: object.key });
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
