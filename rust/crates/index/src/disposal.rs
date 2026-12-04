use rtdb_keys::storage::crypt::{lineage, lineage_secrets};
use rtdb_keys::storage::{ObjectStore, sealing::Passthrough, versioned};
use rtdb_store::ObjectRead;
use rtdb_types::store::ObjectKey;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

#[derive(Debug)]
pub struct DisposalTombstone {
    key: ObjectKey,
    parent: Option<Uuid>,
}

impl DisposalTombstone {
    pub fn parent(&self) -> Option<Uuid> { self.parent }

    pub async fn write(store: &dyn ObjectStore, db: Uuid, parent: Option<Uuid>) -> Result<()> {
        let version = Passthrough::tombstone(db, Uuid::new_v4())?;
        store.write(version.key(), bytes::Bytes::copy_from_slice(parent.unwrap_or(db).as_bytes()), rtdb_store::Precondition::Absent).await?;
        Ok(())
    }

    pub async fn read(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<Self>> {
        let prefix = ObjectKey::new(format!("disposed/{}", db.simple()))?;
        let mut observed = Vec::new();
        for object in store.list(Some(&prefix)).await? {
            let version = object.key.as_str().strip_prefix(prefix.as_str()).and_then(|tail| tail.strip_prefix('/'));
            if version.and_then(|id| Uuid::parse_str(id).ok()).is_none() {
                return Err(Anomaly::unsupported("rtdb/disposal-tombstone-format", "A disposal tombstone has no version"));
            }
            match store.read_object(&object.key, ObjectRead::Fresh).await {
                Ok(bytes) => {
                    let parent = Uuid::from_slice(&bytes).map_err(|_| Anomaly::fault(
                        "rtdb/disposal-tombstone", "A disposal tombstone has a malformed parent id"))?;
                    observed.push(Self { key: object.key, parent: (parent != db).then_some(parent) });
                }
                Err(rtdb_types::store::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(observed)
    }

    // The publication's unique key is the version precondition. A later write uses a different key.
    pub async fn delete(self, store: &dyn ObjectStore) -> Result<()> {
        versioned::delete_missing_ok(store, &self.key).await
    }
}

/// Records that a lost database's newest root object no longer counts as a current root of its lineage.
pub fn loss_released(db_id: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::collection(&format!("loss-released/{}", db_id.simple()))?)
}

pub async fn released(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    match store.read_object(loss_released(db_id)?.key(), ObjectRead::Fresh).await {
        Ok(_) => Ok(true),
        Err(rtdb_types::store::Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub async fn disposed(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    Ok(!DisposalTombstone::read(store, db_id).await?.is_empty())
}

/// Deletes the tombstone of the disposed `child`, which has left `parent`'s children, once no registry of `parent` pins
/// it: nothing reads it any more, and its `End` head answers every later claim of its id.
/// A tombstone a pin still needs stays, and the release of that pin, by the parent's writer or by the parent's own
/// disposal, comes back for it.
pub async fn forget_left_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<()> {
    let observed = DisposalTombstone::read(store, child).await?;
    if observed.is_empty() || lineage::lineage(store, parent).await?.children.contains(&child)
        || lineage::exists(store, child).await? || lineage_secrets::has_birth(store, child).await?
    {
        return Ok(());
    }
    let pinned = child_is_pinned(store, parent, child).await?;
    if pinned { return Ok(()); }
    let observed = observed.into_iter().filter(|tombstone| tombstone.parent == Some(parent)).collect();
    forget_tombstones(store, child, observed).await
}

async fn child_is_pinned(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<bool> {
    Ok(crate::root_registry::read_registry(store, parent).await?
        .is_some_and(|registry| registry.pins.iter().any(|pin| pin.child == child)))
}

/// Removes the observed tombstones after clearing any loss release marker.
pub async fn forget_tombstones(store: &dyn ObjectStore, db: Uuid, observed: Vec<DisposalTombstone>) -> Result<()> {
    if observed.is_empty() { return Ok(()); }
    if released(store, db).await? {
        versioned::delete_missing_ok(store, loss_released(db)?.key()).await?;
    }
    for tombstone in observed {
        tombstone.delete(store).await?;
    }
    Ok(())
}
