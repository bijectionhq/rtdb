//! Owed custody key destroys: `collection/custody-due/<lineage>/<origin>/<group>`, one create-only record per key the
//! fork family `lineage` owes to destroy, keyed by the key and not by any database.
//!
//! The record is written before the revocation that owes it is acknowledged, and before any revocation record names the
//! group, so no move, drop, loss or disposal of a database can discard it.
//! Collection executes it once the origin's masking mark names the revocation, so a reader that meets the missing key
//! finds the revocation explaining it: it destroys the key in the key home, then deletes the record.

use rtdb_store::ObjectRead;
use bytes::Bytes;
use rtdb_types::store::Error as StorageError;
use crate::storage::sealing::Passthrough;
use rtdb_types::store::ObjectKey;
use crate::storage::ObjectStore;
use rtdb_types::{Anomaly, Result, Timestamp};
use uuid::Uuid;

use crate::storage::upload_tags::hex;
use crate::storage::versioned::{delete_missing_ok, framed, unframed};

const DUE: &str = "collection/custody-due";
const FORMAT: u8 = 1;

/// One owed destroy: the key of `group`, created by `origin`, in the fork family `lineage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OwedDestroy {
    pub lineage: Uuid,
    pub origin: Uuid,
    pub group: [u8; 16],
}

impl OwedDestroy {
    fn record(&self) -> Result<Passthrough> {
        Ok(Passthrough::collection(&format!("custody-due/{}/{}/{}", self.lineage.simple(), self.origin.simple(), hex(&self.group)))?)
    }

    fn key(&self) -> Result<ObjectKey> {
        Ok(self.record()?.key().clone())
    }

    fn parse(lineage: Uuid, key: &ObjectKey) -> Result<Self> {
        let malformed = || Anomaly::fault("rtdb/custody-due", format!("{key} is not an owed custody destroy"));
        let mut parts = key.as_str().strip_prefix(&format!("{DUE}/{}/", lineage.simple())).ok_or_else(malformed)?.split('/');
        let origin = parts.next().and_then(|origin| Uuid::try_parse(origin).ok()).ok_or_else(malformed)?;
        let group = parts.next().and_then(|group| u128::from_str_radix(group, 16).ok().filter(|_| group.len() == 32))
            .ok_or_else(malformed)?.to_be_bytes();
        if parts.next().is_some() { return Err(malformed()); }
        Ok(Self { lineage, origin, group })
    }
}

fn lineage_prefix(lineage: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{DUE}/{}", lineage.simple()))?)
}

/// What a record holds: the position of the origin's revocation that owes the destroy, and its legal deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owed {
    pub destroy: OwedDestroy,
    pub revocation: u64,
    pub deadline: Timestamp,
}

/// Records `owed`. A repeat keeps the first.
pub async fn owe(store: &dyn ObjectStore, owed: Owed) -> Result<()> {
    let body = [owed.revocation.to_be_bytes(), owed.deadline.0.to_be_bytes()].concat();
    match owed.destroy.record()?.write(store, framed(FORMAT, &body)).await {
        Ok(_) | Err(StorageError::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Every destroy the fork family `lineage` owes.
pub async fn owed(store: &dyn ObjectStore, lineage: Uuid) -> Result<Vec<Owed>> {
    listed(store, lineage, lineage_prefix(lineage)?).await
}

pub async fn owed_by(store: &dyn ObjectStore, lineage: Uuid, origin: Uuid) -> Result<Vec<Owed>> {
    let prefix = ObjectKey::new(format!("{DUE}/{}/{}", lineage.simple(), origin.simple()))?;
    listed(store, lineage, prefix).await
}

async fn listed(store: &dyn ObjectStore, lineage: Uuid, prefix: ObjectKey) -> Result<Vec<Owed>> {
    let mut owed = Vec::new();
    for object in store.list(Some(&prefix)).await? {
        let destroy = OwedDestroy::parse(lineage, &object.key)?;
        let bytes = match store.read_object(&object.key, ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            // Executed between the list and the read.
            Err(StorageError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let (revocation, deadline) = body(&bytes)?;
        owed.push(Owed { destroy, revocation, deadline });
    }
    Ok(owed)
}

fn body(bytes: &Bytes) -> Result<(u64, Timestamp)> {
    let body = unframed(bytes, FORMAT, "rtdb/custody-due-format", "An owed custody destroy")?;
    let body: [u8; 16] = body.try_into().map_err(|_| Anomaly::fault("rtdb/custody-due", "An owed custody destroy is malformed"))?;
    let (revocation, deadline) = body.split_at(8);
    Ok((u64::from_be_bytes(revocation.try_into().expect("eight bytes")), Timestamp(i64::from_be_bytes(deadline.try_into().expect("eight bytes")))))
}

/// Deletes the record of `owed` once its key is destroyed.
pub async fn discharged(store: &dyn ObjectStore, owed: OwedDestroy) -> Result<()> {
    delete_missing_ok(store, &owed.key()?).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::storage::memory_store::MemoryStore;

    use super::*;

    const LINEAGE: Uuid = Uuid::from_u128(1);
    const ORIGIN: Uuid = Uuid::from_u128(2);

    #[tokio::test]
    async fn an_origin_listing_does_not_read_another_origins_records() {
        let store = MemoryStore::default();
        let destroy = OwedDestroy { lineage: LINEAGE, origin: ORIGIN, group: [5; 16] };
        let request = Owed { destroy, revocation: 7, deadline: Timestamp(100) };
        super::owe(&store, request).await.unwrap();
        let foreign = OwedDestroy { origin: Uuid::from_u128(3), ..destroy };
        foreign.record().unwrap().write(&store, Bytes::from_static(b"bad format")).await.unwrap();

        assert_eq!(owed_by(&store, LINEAGE, ORIGIN).await.unwrap(), [request]);
        assert!(owed(&store, LINEAGE).await.is_err());
    }

    #[tokio::test]
    async fn an_owed_destroy_is_listed_by_its_family_until_it_is_discharged_and_a_repeat_keeps_the_first_deadline() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let destroy = OwedDestroy { lineage: LINEAGE, origin: ORIGIN, group: [5; 16] };
        let owed = Owed { destroy, revocation: 7, deadline: Timestamp(100) };
        let other = Owed { destroy: OwedDestroy { lineage: Uuid::from_u128(9), ..destroy }, revocation: 8, deadline: Timestamp(300) };
        super::owe(store.as_ref(), owed).await.unwrap();
        super::owe(store.as_ref(), Owed { deadline: Timestamp(200), ..owed }).await.unwrap();
        super::owe(store.as_ref(), other).await.unwrap();

        assert_eq!(super::owed(store.as_ref(), LINEAGE).await.unwrap(), [owed]);
        discharged(store.as_ref(), destroy).await.unwrap();
        discharged(store.as_ref(), destroy).await.unwrap();
        assert!(super::owed(store.as_ref(), LINEAGE).await.unwrap().is_empty());
        assert_eq!(super::owed(store.as_ref(), other.destroy.lineage).await.unwrap(), [other], "another family's stays");
    }
}
